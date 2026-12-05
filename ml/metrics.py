from typing import Dict, Tuple
import numpy as np
from pyspark.sql import DataFrame, functions as F


def evaluate_regression(
    df: DataFrame,
    label_col: str = "target_level_next",
    pred_col: str = "level_pred",
) -> Dict[str, float]:
    """Tính RMSE, MAE, R2 (NSE) và RMSE trên top 5% ngày mực nước cao nhất."""
    valid = df.select(
        F.col(label_col).cast("double").alias("y"),
        F.col(pred_col).cast("double").alias("y_hat"),
    ).dropna()

    stats = valid.agg(
        F.count("*").alias("n"),
        F.avg("y").alias("y_mean"),
        F.avg(F.abs(F.col("y") - F.col("y_hat"))).alias("mae"),
        F.avg(F.pow(F.col("y") - F.col("y_hat"), 2)).alias("mse"),
        F.sum(F.pow(F.col("y") - F.col("y_hat"), 2)).alias("sse"),
    ).collect()[0]

    y_mean = stats["y_mean"]
    sst = valid.agg(F.sum(F.pow(F.col("y") - F.lit(y_mean), 2)).alias("sst")).collect()[0]["sst"]

    rmse = stats["mse"] ** 0.5
    nse = 1.0 - (stats["sse"] / sst) if sst and sst > 0 else float("nan")

    p95 = valid.approxQuantile("y", [0.95], 0.001)[0]
    top5_mse = (
        valid.filter(F.col("y") >= F.lit(p95))
             .agg(F.avg(F.pow(F.col("y") - F.col("y_hat"), 2)).alias("mse_top5"))
             .collect()[0]["mse_top5"]
    )
    rmse_top5 = top5_mse ** 0.5 if top5_mse is not None else float("nan")

    return {
        "n": int(stats["n"]),
        "RMSE": round(rmse, 4),
        "MAE": round(stats["mae"], 4),
        "R2_NSE": round(nse, 4),
        "RMSE_top5pct": round(rmse_top5, 4),
        "p95_level_m": round(p95, 2),
    }


def compute_pr_curve(
    y_true: np.ndarray,
    y_prob: np.ndarray,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, float]:
    """
    Tính chính xác Precision, Recall, Thresholds và PR-AUC (Average Precision) bằng thuần NumPy.
    """
    y_true = np.asarray(y_true, dtype=np.int32)
    y_prob = np.asarray(y_prob, dtype=np.float64)

    order = np.argsort(-y_prob, kind="mergesort")
    y_sorted = y_true[order]
    p_sorted = y_prob[order]

    # Chỉ lấy điểm cuối của mỗi nhóm xác suất trùng nhau để tránh sai số khi có tie
    distinct_idx = np.where(np.diff(p_sorted))[0]
    threshold_idxs = np.r_[distinct_idx, y_sorted.size - 1]

    tps = np.cumsum(y_sorted)[threshold_idxs]
    fps = (1 + threshold_idxs) - tps
    thresholds = p_sorted[threshold_idxs]

    total_pos = int(y_sorted.sum())
    recalls = tps / total_pos if total_pos > 0 else np.zeros_like(tps, dtype=np.float64)
    precisions = tps / (tps + fps)

    # Average Precision (tích phân bậc thang chuẩn dưới đường cong PR)
    recalls_ext = np.r_[0.0, recalls]
    pr_auc = float(np.sum(np.diff(recalls_ext) * precisions))
    return precisions, recalls, thresholds, pr_auc


def select_threshold_for_recall(
    y_true: np.ndarray,
    y_prob: np.ndarray,
    min_recall: float = 0.90,
) -> Dict[str, float]:
    """Chọn ngưỡng trên Validation đạt Recall >= min_recall với Precision cao nhất."""
    precisions, recalls, thresholds, pr_auc = compute_pr_curve(y_true, y_prob)

    mask = recalls >= min_recall
    if np.any(mask):
        cand_indices = np.where(mask)[0]
        # Ưu tiên Precision cao nhất; nếu bằng nhau chọn ngưỡng cao hơn (ít báo động giả hơn)
        best_pos = cand_indices[np.argmax(precisions[cand_indices])]
    else:
        best_pos = int(np.argmax(recalls))

    return {
        "threshold": round(float(thresholds[best_pos]), 6),
        "val_recall": round(float(recalls[best_pos]), 4),
        "val_precision": round(float(precisions[best_pos]), 4),
        "val_pr_auc": round(float(pr_auc), 4),
    }


def evaluate_classification(
    df: DataFrame,
    label_col: str = "target_flood_next",
    pred_col: str = "flood_pred",
    prob_col: str = None,
) -> Dict[str, float]:
    """Tính Confusion Matrix, Recall (POD), Precision, FAR, F1, CSI và PR-AUC."""
    cols = [
        F.col(label_col).cast("int").alias("y"),
        F.col(pred_col).cast("int").alias("y_hat"),
    ]
    if prob_col is not None:
        cols.append(F.col(prob_col).cast("double").alias("prob"))

    valid = df.select(*cols).dropna()

    cm = valid.agg(
        F.sum(F.when((F.col("y") == 1) & (F.col("y_hat") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when((F.col("y") == 0) & (F.col("y_hat") == 1), 1).otherwise(0)).alias("fp"),
        F.sum(F.when((F.col("y") == 1) & (F.col("y_hat") == 0), 1).otherwise(0)).alias("fn"),
        F.sum(F.when((F.col("y") == 0) & (F.col("y_hat") == 0), 1).otherwise(0)).alias("tn"),
    ).collect()[0]

    tp, fp, fn, tn = int(cm["tp"]), int(cm["fp"]), int(cm["fn"]), int(cm["tn"])
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    far = 1.0 - precision if (tp + fp) > 0 else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0.0
    csi = tp / (tp + fn + fp) if (tp + fn + fp) > 0 else 0.0

    pr_auc = None
    if prob_col is not None:
        pdf = valid.select("y", "prob").toPandas()
        _, _, _, pr_auc_val = compute_pr_curve(pdf["y"].to_numpy(), pdf["prob"].to_numpy())
        pr_auc = round(pr_auc_val, 4)

    return {
        "TP": tp,
        "FP": fp,
        "FN": fn,
        "TN": tn,
        "Recall_POD": round(recall, 4),
        "Precision": round(precision, 4),
        "FAR": round(far, 4),
        "F1": round(f1, 4),
        "CSI": round(csi, 4),
        "PR_AUC": pr_auc,
    }