from typing import Dict, Tuple
import numpy as np


def evaluate_regression(y_true: np.ndarray, y_pred: np.ndarray) -> Dict[str, float]:
    """Tính RMSE, MAE, R2 (NSE) và RMSE trên top 5% ngày mực nước cao nhất."""
    y = np.asarray(y_true, dtype=np.float64)
    y_hat = np.asarray(y_pred, dtype=np.float64)

    diff = y - y_hat
    rmse = float(np.sqrt(np.mean(diff ** 2)))
    mae = float(np.mean(np.abs(diff)))
    sse = float(np.sum(diff ** 2))
    sst = float(np.sum((y - np.mean(y)) ** 2))
    nse = 1.0 - (sse / sst) if sst > 0 else float("nan")

    p95 = float(np.quantile(y, 0.95))
    mask_top5 = y >= p95
    rmse_top5 = float(np.sqrt(np.mean((y[mask_top5] - y_hat[mask_top5]) ** 2)))

    return {
        "n": int(y.size),
        "RMSE": round(rmse, 4),
        "MAE": round(mae, 4),
        "R2_NSE": round(nse, 4),
        "RMSE_top5pct": round(rmse_top5, 4),
        "p95_level_m": round(p95, 2),
    }


def compute_pr_curve(
    y_true: np.ndarray,
    y_prob: np.ndarray,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, float]:
    """Tính chính xác Precision, Recall, Thresholds và PR-AUC (Average Precision)."""
    y_true = np.asarray(y_true, dtype=np.int32)
    y_prob = np.asarray(y_prob, dtype=np.float64)

    order = np.argsort(-y_prob, kind="mergesort")
    y_sorted = y_true[order]
    p_sorted = y_prob[order]

    distinct_idx = np.where(np.diff(p_sorted))[0]
    threshold_idxs = np.r_[distinct_idx, y_sorted.size - 1]

    tps = np.cumsum(y_sorted)[threshold_idxs]
    fps = (1 + threshold_idxs) - tps
    thresholds = p_sorted[threshold_idxs]

    total_pos = int(y_sorted.sum())
    recalls = tps / total_pos if total_pos > 0 else np.zeros_like(tps, dtype=np.float64)
    precisions = tps / (tps + fps)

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
    y_true: np.ndarray,
    y_prob: np.ndarray,
    threshold: float,
) -> Dict[str, float]:
    """Tính Confusion Matrix, Recall (POD), Precision, FAR, F1, CSI và PR-AUC."""
    y = np.asarray(y_true, dtype=np.int32)
    p = np.asarray(y_prob, dtype=np.float64)
    y_hat = (p >= threshold).astype(np.int32)

    tp = int(np.sum((y == 1) & (y_hat == 1)))
    fp = int(np.sum((y == 0) & (y_hat == 1)))
    fn = int(np.sum((y == 1) & (y_hat == 0)))
    tn = int(np.sum((y == 0) & (y_hat == 0)))

    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    far = 1.0 - precision if (tp + fp) > 0 else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0.0
    csi = tp / (tp + fn + fp) if (tp + fn + fp) > 0 else 0.0

    _, _, _, pr_auc = compute_pr_curve(y, p)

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
        "PR_AUC": round(pr_auc, 4),
    }