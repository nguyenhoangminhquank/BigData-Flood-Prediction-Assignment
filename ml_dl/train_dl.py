import argparse
import inspect
import json
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np
import onnxruntime as ort
import pandas as pd
import torch
import torch.nn as nn
import yaml

from ml_dl.config import (
    ARTIFACTS_DIR,
    MLLIB_SILVER_BENCHMARK,
    REPORTS_DIR,
    SEED,
)
from ml_dl.dataset import SplitArrays, build_dl_splits
from ml_dl.metrics import (
    compute_pr_curve,
    evaluate_classification,
    evaluate_regression,
    select_threshold_for_recall,
)
from ml_dl.models import (
    BiGRUAttentionNet,
    ProbExportWrapper,
    ResidualMLPNet,
    TemporalFusionTransformer,
)


def seed_everything(seed: int = SEED) -> None:
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)


def to_gpu_tensors(sp: SplitArrays, device: torch.device) -> Dict[str, torch.Tensor]:
    return {
        "x_tab": torch.from_numpy(sp.x_tab).to(device),
        "x_seq": torch.from_numpy(sp.x_seq).to(device),
        "x_ctx": torch.from_numpy(sp.x_ctx).to(device),
        "station_idx": torch.from_numpy(sp.station_idx).to(device),
        "basin_idx": torch.from_numpy(sp.basin_idx).to(device),
        "y_reg": torch.from_numpy(sp.y_reg).to(device),
        "y_clf": torch.from_numpy(sp.y_clf).to(device),
    }


def forward_model(model: nn.Module, model_type: str, batch: Dict[str, torch.Tensor], idx: torch.Tensor) -> torch.Tensor:
    if model_type == "resmlp":
        return model(batch["x_tab"][idx], batch["station_idx"][idx], batch["basin_idx"][idx])
    return model(batch["x_seq"][idx], batch["x_ctx"][idx], batch["station_idx"][idx], batch["basin_idx"][idx])


def tft_quantile_rmse_loss(preds: torch.Tensor, target: torch.Tensor) -> torch.Tensor:
    """
    Pinball loss cho [P10, P50, P90] kết hợp thành phần RMSE trên P50 (cùng đơn vị mét)
    để vừa hiệu chuẩn dải phân vị, vừa bám sát đỉnh lũ cực đoan > 100 m.
    """
    quantiles = (0.1, 0.5, 0.9)
    pinball = 0.0
    for i, q in enumerate(quantiles):
        err = target - preds[:, i]
        pinball = pinball + torch.mean(torch.maximum(q * err, (q - 1.0) * err))
    rmse_p50 = torch.sqrt(torch.mean((preds[:, 1] - target) ** 2) + 1e-6)
    return pinball + 0.5 * rmse_p50


@torch.no_grad()
def predict_all(
    model: nn.Module,
    model_type: str,
    tensors: Dict[str, torch.Tensor],
    task: str,
    batch_size: int = 4096,
) -> np.ndarray:
    model.eval()
    n = tensors["y_reg"].shape[0]
    outs = []
    for start in range(0, n, batch_size):
        idx = torch.arange(start, min(start + batch_size, n), device=tensors["y_reg"].device)
        out = forward_model(model, model_type, tensors, idx)
        if task == "clf":
            out = torch.sigmoid(out)
        outs.append(out.detach().cpu().numpy())
    return np.concatenate(outs, axis=0)


@torch.no_grad()
def extract_tft_vsn_weights(
    model: TemporalFusionTransformer,
    tensors: Dict[str, torch.Tensor],
    batch_size: int = 4096,
) -> Tuple[np.ndarray, np.ndarray]:
    model.eval()
    n = tensors["y_reg"].shape[0]
    past_sum = None
    ctx_sum = None
    for start in range(0, n, batch_size):
        idx = torch.arange(start, min(start + batch_size, n), device=tensors["y_reg"].device)
        _, pw, cw = model.forward_with_weights(
            tensors["x_seq"][idx], tensors["x_ctx"][idx],
            tensors["station_idx"][idx], tensors["basin_idx"][idx],
        )
        # pw: (B, 7, 5) -> trung bình theo bước thời gian trước rồi cộng tổng theo batch
        pw_mean_t = pw.mean(dim=1).sum(dim=0).cpu().numpy()
        cw_sum = cw.sum(dim=0).cpu().numpy()
        past_sum = pw_mean_t if past_sum is None else past_sum + pw_mean_t
        ctx_sum = cw_sum if ctx_sum is None else ctx_sum + cw_sum
    return past_sum / n, ctx_sum / n


def build_model(model_type: str, task: str, tab_dim: int, seq_dim: int, ctx_dim: int, n_stations: int, n_basins: int) -> nn.Module:
    if model_type == "resmlp":
        return ResidualMLPNet(tab_dim=tab_dim, n_stations=n_stations, n_basins=n_basins, task=task)
    if model_type == "bigru":
        return BiGRUAttentionNet(seq_dim=seq_dim, ctx_dim=ctx_dim, n_stations=n_stations, n_basins=n_basins, task=task)
    if model_type == "tft":
        return TemporalFusionTransformer(seq_dim=seq_dim, ctx_dim=ctx_dim, n_stations=n_stations, n_basins=n_basins, task=task)
    raise ValueError(f"model_type không hợp lệ: {model_type}")


def train_one_model(
    model_type: str,
    task: str,
    tr_t: Dict[str, torch.Tensor],
    va_t: Dict[str, torch.Tensor],
    va_split: SplitArrays,
    tab_dim: int,
    seq_dim: int,
    ctx_dim: int,
    n_stations: int,
    n_basins: int,
    device: torch.device,
    epochs: int = 35,
    batch_size: int = 1024,
    lr: float = 1e-3,
    patience: int = 7,
) -> Tuple[nn.Module, float]:
    seed_everything(SEED)
    model = build_model(model_type, task, tab_dim, seq_dim, ctx_dim, n_stations, n_basins).to(device)
    optimizer = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=1e-4)
    scheduler = torch.optim.lr_scheduler.CosineAnnealingLR(optimizer, T_max=epochs, eta_min=1e-5)

    if task == "clf":
        n_pos = float(tr_t["y_clf"].sum().item())
        n_neg = float(tr_t["y_clf"].shape[0] - n_pos)
        pos_weight = torch.tensor([n_neg / max(n_pos, 1.0)], device=device)
        criterion = nn.BCEWithLogitsLoss(pos_weight=pos_weight)
    else:
        criterion = nn.MSELoss()

    n_train = tr_t["y_reg"].shape[0]
    best_metric = float("inf") if task == "reg" else -1.0
    best_state = None
    no_improve = 0
    t0 = time.time()

    for ep in range(1, epochs + 1):
        model.train()
        perm = torch.randperm(n_train, device=device)
        total_loss = 0.0
        n_batches = 0

        for start in range(0, n_train, batch_size):
            idx = perm[start : start + batch_size]
            optimizer.zero_grad(set_to_none=True)
            out = forward_model(model, model_type, tr_t, idx)

            if task == "reg":
                y = tr_t["y_reg"][idx]
                loss = tft_quantile_rmse_loss(out, y) if model_type == "tft" else criterion(out, y)
            else:
                y = tr_t["y_clf"][idx]
                loss = criterion(out, y)

            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 2.0)
            optimizer.step()
            total_loss += float(loss.item())
            n_batches += 1

        scheduler.step()

        # Đánh giá trên Validation để Early Stopping
        val_out = predict_all(model, model_type, va_t, task)
        if task == "reg":
            val_pred = val_out[:, 1] if model_type == "tft" else val_out
            val_rmse = evaluate_regression(va_split.y_reg, val_pred)["RMSE"]
            improved = val_rmse < best_metric - 1e-4
            cur_val = val_rmse
        else:
            _, _, _, val_prauc = compute_pr_curve(va_split.y_clf, val_out)
            improved = val_prauc > best_metric + 1e-4
            cur_val = val_prauc

        if improved:
            best_metric = cur_val
            best_state = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}
            no_improve = 0
        else:
            no_improve += 1
            if no_improve >= patience:
                break

    elapsed = time.time() - t0
    model.load_state_dict(best_state)
    model.to(device)
    m_label = "Val RMSE" if task == "reg" else "Val PR-AUC"
    print(f"    -> Xong {model_type}/{task} sau {ep} epochs ({elapsed:.1f}s) | Best {m_label} = {best_metric:.4f}")
    return model, elapsed


def export_and_verify_onnx(
    model: nn.Module,
    model_type: str,
    task: str,
    va_split: SplitArrays,
    onnx_path: Path,
    device: torch.device,
) -> float:
    """Export sang ONNX (opset 17, legacy TorchScript an toàn cho GRU/LSTM) và kiểm chứng sai số trên CPU."""
    onnx_path.parent.mkdir(parents=True, exist_ok=True)
    export_model = ProbExportWrapper(model) if task == "clf" else model
    export_model = export_model.eval().cpu()

    sample_n = min(64, len(va_split.y_reg))
    st_cpu = torch.from_numpy(va_split.station_idx[:sample_n])
    bs_cpu = torch.from_numpy(va_split.basin_idx[:sample_n])

    if model_type == "resmlp":
        x_tab_cpu = torch.from_numpy(va_split.x_tab[:sample_n])
        dummy_inputs = (x_tab_cpu, st_cpu, bs_cpu)
        input_names = ["x_tab", "station_idx", "basin_idx"]
        ort_feed = {
            "x_tab": va_split.x_tab[:sample_n],
            "station_idx": va_split.station_idx[:sample_n],
            "basin_idx": va_split.basin_idx[:sample_n],
        }
    else:
        x_seq_cpu = torch.from_numpy(va_split.x_seq[:sample_n])
        x_ctx_cpu = torch.from_numpy(va_split.x_ctx[:sample_n])
        dummy_inputs = (x_seq_cpu, x_ctx_cpu, st_cpu, bs_cpu)
        input_names = ["x_seq", "x_ctx", "station_idx", "basin_idx"]
        ort_feed = {
            "x_seq": va_split.x_seq[:sample_n],
            "x_ctx": va_split.x_ctx[:sample_n],
            "station_idx": va_split.station_idx[:sample_n],
            "basin_idx": va_split.basin_idx[:sample_n],
        }

    dynamic_axes = {name: {0: "batch"} for name in input_names}
    dynamic_axes["output"] = {0: "batch"}

    export_kwargs = dict(
        f=str(onnx_path),
        input_names=input_names,
        output_names=["output"],
        dynamic_axes=dynamic_axes,
        opset_version=17,
        do_constant_folding=True,
    )
    # PyTorch 2.6+ hỗ trợ dynamo=False để tránh lỗi export trên GRU/LSTM với dynamic batch
    if "dynamo" in inspect.signature(torch.onnx.export).parameters:
        export_kwargs["dynamo"] = False

    with torch.no_grad():
        torch_out = export_model(*dummy_inputs).numpy()
        torch.onnx.export(export_model, dummy_inputs, **export_kwargs)

    # Kiểm chứng chéo bằng ONNX Runtime CPU (môi trường giống laptop Docker)
    sess = ort.InferenceSession(str(onnx_path), providers=["CPUExecutionProvider"])
    ort_out = sess.run(["output"], ort_feed)[0]
    max_diff = float(np.max(np.abs(torch_out - ort_out)))

    model.to(device)
    size_kb = onnx_path.stat().st_size / 1024.0
    print(f"       [ONNX] {onnx_path.name} ({size_kb:.1f} KB) | max_abs_diff CPU vs PyTorch = {max_diff:.2e}")
    return max_diff


def parse_args():
    ap = argparse.ArgumentParser(description="Huấn luyện 3 mô hình DL (ResMLP, BiGRU+Attn, TFT) & xuất ONNX")
    ap.add_argument("--source", choices=["raw", "noisy", "silver"], default="silver")
    ap.add_argument("--scenario", choices=["A", "B"], default="B")
    ap.add_argument("--forecast-noise", type=float, default=0.0)
    ap.add_argument("--models", nargs="+", choices=["resmlp", "bigru", "tft"], default=["resmlp", "bigru", "tft"])
    ap.add_argument("--epochs", type=int, default=35)
    ap.add_argument("--batch-size", type=int, default=1024)
    ap.add_argument("--min-recall", type=float, default=0.90)
    ap.add_argument("--export-onnx", action="store_true")
    return ap.parse_args()


def main():
    args = parse_args()
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    tag = f"{args.source}_sc{args.scenario}_noise{int(args.forecast_noise * 100)}"
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    onnx_dir = ARTIFACTS_DIR / "onnx"

    print(f"=== DL TRAIN | device={device} | source={args.source} | scenario={args.scenario} | noise=±{args.forecast_noise*100:.0f}% ===")
    tr_sp, va_sp, te_sp, meta = build_dl_splits(
        source=args.source,
        scenario=args.scenario,
        forecast_noise_pct=args.forecast_noise,
    )
    print(f"    Train={len(tr_sp.y_reg):,} | Val={len(va_sp.y_reg):,} | Test={len(te_sp.y_reg):,}")

    tr_t = to_gpu_tensors(tr_sp, device)
    va_t = to_gpu_tensors(va_sp, device)
    te_t = to_gpu_tensors(te_sp, device)

    tab_dim = tr_sp.x_tab.shape[-1]
    seq_dim = tr_sp.x_seq.shape[-1]
    ctx_dim = tr_sp.x_ctx.shape[-1]
    n_stations = len(meta["station_to_idx"])
    n_basins = len(meta["basin_to_idx"])

    display_names = {
        "resmlp": "ResidualMLP+Emb",
        "bigru": "BiGRU+Attention",
        "tft": "TFT",
    }

    reg_rows: List[dict] = []
    clf_rows: List[dict] = []
    pr_rows: List[dict] = []
    vsn_rows: List[dict] = []

    # Lưu mẫu dự báo trạm ASIA_0009 (Test) để vẽ biểu đồ so sánh đỉnh lũ & dải P10-P90
    sample_mask = te_sp.station_ids == "ASIA_0009"
    sample_df = pd.DataFrame({
        "station_id": te_sp.station_ids[sample_mask],
        "target_event_time": te_sp.target_dates[sample_mask],
        "target_level_next": te_sp.y_reg[sample_mask],
        "target_flood_next": te_sp.y_clf[sample_mask].astype(int),
    })

    # Nạp cấu hình thresholds_dl.yaml hiện có (nếu chạy nối tiếp nhiều kịch bản)
    thresh_yaml_path = ARTIFACTS_DIR / "thresholds_dl.yaml"
    if thresh_yaml_path.exists():
        with open(thresh_yaml_path, "r", encoding="utf-8") as f:
            dl_cfg = yaml.safe_load(f) or {}
    else:
        dl_cfg = {}
    dl_cfg.setdefault("scenarios", {})
    dl_cfg["scenarios"][args.scenario] = {
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": args.source,
        "forecast_noise_pct": args.forecast_noise,
        "preprocess_path": f"ml_dl/artifacts/preprocess_scenario_{args.scenario}.json",
        "models": {},
    }

    for m_type in args.models:
        m_label = display_names[m_type]
        print(f"\n-------------------- {m_label} (Scenario {args.scenario}) --------------------")
        m_cfg = {}

        # 1. Hồi quy mực nước t+1
        reg_model, reg_sec = train_one_model(
            m_type, "reg", tr_t, va_t, va_sp,
            tab_dim, seq_dim, ctx_dim, n_stations, n_basins,
            device, epochs=args.epochs, batch_size=args.batch_size,
        )
        for split_name, tens, sp in [("Val", va_t, va_sp), ("Test", te_t, te_sp)]:
            raw_pred = predict_all(reg_model, m_type, tens, "reg")
            if m_type == "tft":
                p10, p50, p90 = raw_pred[:, 0], raw_pred[:, 1], raw_pred[:, 2]
                coverage = float(np.mean((sp.y_reg >= p10) & (sp.y_reg <= p90)))
                m_dict = evaluate_regression(sp.y_reg, p50)
                m_dict["PI80_Coverage"] = round(coverage, 4)
                if split_name == "Test":
                    sample_df["TFT_P10"] = p10[sample_mask]
                    sample_df["TFT_P50"] = p50[sample_mask]
                    sample_df["TFT_P90"] = p90[sample_mask]
            else:
                m_dict = evaluate_regression(sp.y_reg, raw_pred)
                m_dict["PI80_Coverage"] = None
                if split_name == "Test":
                    sample_df[f"{m_type}_pred"] = raw_pred[sample_mask]

            reg_rows.append({
                "Source": args.source,
                "ForecastNoise": args.forecast_noise,
                "Scenario": args.scenario,
                "Model": m_label,
                "Split": split_name,
                "TrainSec": round(reg_sec, 1),
                **m_dict,
            })
            print(
                f"    [Reg {split_name}] RMSE={m_dict['RMSE']} | MAE={m_dict['MAE']} | "
                f"R2(NSE)={m_dict['R2_NSE']} | RMSE_top5%={m_dict['RMSE_top5pct']}"
                + (f" | P10-P90 cov={m_dict['PI80_Coverage']}" if m_dict["PI80_Coverage"] is not None else "")
            )

        if m_type == "tft":
            pw, cw = extract_tft_vsn_weights(reg_model, te_t)
            for fname, w in zip(meta["past_seq_features"], pw):
                vsn_rows.append({"Task": "reg", "Group": "past_seq", "Feature": fname, "Weight": round(float(w), 5)})
            for fname, w in zip(meta["context_features"], cw):
                vsn_rows.append({"Task": "reg", "Group": "context_future", "Feature": fname, "Weight": round(float(w), 5)})

        if args.export_onnx:
            reg_onnx = onnx_dir / f"{m_type}_reg_scenario_{args.scenario}.onnx"
            export_and_verify_onnx(reg_model, m_type, "reg", va_sp, reg_onnx, device)
            m_cfg["regression_onnx_path"] = str(reg_onnx.relative_to(ARTIFACTS_DIR.parent.parent))

        # 2. Phân loại nguy cơ ngập t+1
        clf_model, clf_sec = train_one_model(
            m_type, "clf", tr_t, va_t, va_sp,
            tab_dim, seq_dim, ctx_dim, n_stations, n_basins,
            device, epochs=args.epochs, batch_size=args.batch_size,
        )
        val_prob = predict_all(clf_model, m_type, va_t, "clf")
        test_prob = predict_all(clf_model, m_type, te_t, "clf")

        thresh_info = select_threshold_for_recall(va_sp.y_clf, val_prob, min_recall=args.min_recall)
        chosen_thresh = thresh_info["threshold"]

        precs, recs, ths, _ = compute_pr_curve(va_sp.y_clf, val_prob)
        step = max(1, len(recs) // 400)
        for p_i, r_i, t_i in zip(precs[::step], recs[::step], ths[::step]):
            pr_rows.append({
                "Scenario": args.scenario,
                "Model": m_label,
                "Recall": round(float(r_i), 5),
                "Precision": round(float(p_i), 5),
                "Threshold": round(float(t_i), 6),
            })

        for split_name, y_true, prob in [("Val", va_sp.y_clf, val_prob), ("Test", te_sp.y_clf, test_prob)]:
            m_dict = evaluate_classification(y_true, prob, threshold=chosen_thresh)
            clf_rows.append({
                "Source": args.source,
                "ForecastNoise": args.forecast_noise,
                "Scenario": args.scenario,
                "Model": m_label,
                "Split": split_name,
                "Threshold": chosen_thresh,
                "TrainSec": round(clf_sec, 1),
                **m_dict,
            })
            print(
                f"    [Clf {split_name}] Thresh={chosen_thresh} | Recall={m_dict['Recall_POD']} | "
                f"Prec={m_dict['Precision']} | FP={m_dict['FP']} | FN={m_dict['FN']} | "
                f"CSI={m_dict['CSI']} | PR-AUC={m_dict['PR_AUC']}"
            )

        if m_type == "tft":
            pw, cw = extract_tft_vsn_weights(clf_model, te_t)
            for fname, w in zip(meta["past_seq_features"], pw):
                vsn_rows.append({"Task": "clf", "Group": "past_seq", "Feature": fname, "Weight": round(float(w), 5)})
            for fname, w in zip(meta["context_features"], cw):
                vsn_rows.append({"Task": "clf", "Group": "context_future", "Feature": fname, "Weight": round(float(w), 5)})

        m_cfg["alert_threshold"] = chosen_thresh
        m_cfg["val_recall"] = thresh_info["val_recall"]
        m_cfg["val_precision"] = thresh_info["val_precision"]
        m_cfg["val_pr_auc"] = thresh_info["val_pr_auc"]

        if args.export_onnx:
            clf_onnx = onnx_dir / f"{m_type}_clf_scenario_{args.scenario}.onnx"
            export_and_verify_onnx(clf_model, m_type, "clf", va_sp, clf_onnx, device)
            m_cfg["classification_onnx_path"] = str(clf_onnx.relative_to(ARTIFACTS_DIR.parent.parent))

        dl_cfg["scenarios"][args.scenario]["models"][m_type] = m_cfg

    # Lưu báo cáo & artifacts
    reg_df = pd.DataFrame(reg_rows)
    clf_df = pd.DataFrame(clf_rows)
    reg_df.to_csv(REPORTS_DIR / f"dl_regression_{tag}.csv", index=False)
    clf_df.to_csv(REPORTS_DIR / f"dl_classification_{tag}.csv", index=False)
    pd.DataFrame(pr_rows).to_csv(REPORTS_DIR / f"dl_pr_curves_{tag}.csv", index=False)
    sample_df.sort_values("target_event_time").to_csv(REPORTS_DIR / f"dl_sample_ASIA_0009_{tag}.csv", index=False)
    if vsn_rows:
        pd.DataFrame(vsn_rows).to_csv(REPORTS_DIR / f"dl_tft_vsn_weights_{tag}.csv", index=False)

    if args.export_onnx:
        ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
        prep_path = ARTIFACTS_DIR / f"preprocess_scenario_{args.scenario}.json"
        with open(prep_path, "w", encoding="utf-8") as f:
            json.dump(meta, f, indent=2)
        with open(thresh_yaml_path, "w", encoding="utf-8") as f:
            yaml.safe_dump(dl_cfg, f, sort_keys=False, allow_unicode=True)
        print(f"\n[Saved] {prep_path} và {thresh_yaml_path}")

    # In bảng đối chiếu tổng hợp trên tập Test (kèm mốc Spark MLlib khi chạy Silver B noise=0)
    print("\n==================== TỔNG HỢP HỒI QUY (TEST) ====================")
    reg_test = reg_df[reg_df["Split"] == "Test"][["Model", "RMSE", "MAE", "R2_NSE", "RMSE_top5pct", "PI80_Coverage"]]
    if args.source == "silver" and args.scenario == "B" and args.forecast_noise == 0.0:
        reg_test = pd.concat([pd.DataFrame(MLLIB_SILVER_BENCHMARK["regression_B_noise0"]), reg_test], ignore_index=True)
    print(reg_test.to_string(index=False))

    print("\n==================== TỔNG HỢP PHÂN LOẠI (TEST) ====================")
    clf_test = clf_df[clf_df["Split"] == "Test"][["Model", "TP", "FP", "FN", "Recall_POD", "Precision", "CSI", "PR_AUC"]]
    if args.source == "silver" and args.scenario == "B" and args.forecast_noise == 0.0:
        clf_test = pd.concat([pd.DataFrame(MLLIB_SILVER_BENCHMARK["classification_B_noise0"]), clf_test], ignore_index=True)
    print(clf_test.to_string(index=False))


if __name__ == "__main__":
    main()