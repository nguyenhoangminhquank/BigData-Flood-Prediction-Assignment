import argparse
import json
from pathlib import Path
from typing import Dict, Tuple

import numpy as np
import onnxruntime as ort
import pandas as pd
import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _apply_scaler(arr: np.ndarray, stats: Dict[str, list]) -> np.ndarray:
    orig_shape = arr.shape
    feat_dim = orig_shape[-1]
    a = arr.reshape(-1, feat_dim).astype(np.float64, copy=True)

    medians = np.asarray(stats["median"], dtype=np.float64)
    mean = np.asarray(stats["mean"], dtype=np.float64)
    std = np.asarray(stats["std"], dtype=np.float64)

    nan_mask = np.isnan(a)
    if nan_mask.any():
        a[nan_mask] = np.take(medians, np.where(nan_mask)[1])

    return ((a - mean) / std).reshape(orig_shape).astype(np.float32)


class ONNXFloodPredictor:
    """
    Wrapper suy luận ONNX thuần CPU (không cần PyTorch) dùng để chuyển từ PC sang Laptop/Docker.
    Cho phép ghép tự do mô hình Hồi quy (mặc định 'resmlp') và Phân loại (mặc định 'tft').
    """

    def __init__(
        self,
        scenario: str = "B",
        reg_model: str = "resmlp",
        clf_model: str = "tft",
        artifacts_dir: Path = None,
    ):
        self.scenario = scenario
        self.reg_model = reg_model
        self.clf_model = clf_model
        self.artifacts_dir = Path(artifacts_dir) if artifacts_dir else (PROJECT_ROOT / "ml_dl" / "artifacts")

        with open(self.artifacts_dir / "thresholds_dl.yaml", "r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f)
        sc_cfg = cfg["scenarios"][scenario]

        with open(PROJECT_ROOT / sc_cfg["preprocess_path"], "r", encoding="utf-8") as f:
            self.prep = json.load(f)

        reg_path = PROJECT_ROOT / sc_cfg["models"][reg_model]["regression_onnx_path"]
        clf_path = PROJECT_ROOT / sc_cfg["models"][clf_model]["classification_onnx_path"]
        self.threshold = float(sc_cfg["models"][clf_model]["alert_threshold"])

        opts = ort.SessionOptions()
        opts.intra_op_num_threads = 2
        self.reg_sess = ort.InferenceSession(str(reg_path), sess_options=opts, providers=["CPUExecutionProvider"])
        self.clf_sess = ort.InferenceSession(str(clf_path), sess_options=opts, providers=["CPUExecutionProvider"])

    def _run_session(
        self,
        sess: ort.InferenceSession,
        model_type: str,
        x_tab: np.ndarray,
        x_seq: np.ndarray,
        x_ctx: np.ndarray,
        st_idx: np.ndarray,
        bs_idx: np.ndarray,
    ) -> np.ndarray:
        if model_type == "resmlp":
            feed = {"x_tab": x_tab, "station_idx": st_idx, "basin_idx": bs_idx}
        else:
            feed = {"x_seq": x_seq, "x_ctx": x_ctx, "station_idx": st_idx, "basin_idx": bs_idx}
        return sess.run(["output"], feed)[0]

    def predict_batch(
        self,
        x_tab_raw: np.ndarray,
        x_seq_raw: np.ndarray,
        x_ctx_raw: np.ndarray,
        station_ids: list,
        basins: list,
    ) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
        """
        Nhận dữ liệu chưa chuẩn hóa, tự chuẩn hóa bằng preprocess.json và chạy ONNX CPU.
        Trả về: (level_pred, flood_prob, is_alert).
        """
        st_map = self.prep["station_to_idx"]
        bs_map = self.prep["basin_to_idx"]
        st_idx = np.asarray([st_map[s] for s in station_ids], dtype=np.int64)
        bs_idx = np.asarray([bs_map[b] for b in basins], dtype=np.int64)

        x_tab = _apply_scaler(x_tab_raw, self.prep["scalers"]["tabular"])
        x_seq = _apply_scaler(x_seq_raw, self.prep["scalers"]["past_seq"])
        x_ctx = _apply_scaler(x_ctx_raw, self.prep["scalers"]["context"])

        reg_out = self._run_session(self.reg_sess, self.reg_model, x_tab, x_seq, x_ctx, st_idx, bs_idx)
        level_pred = reg_out[:, 1] if self.reg_model == "tft" else reg_out

        flood_prob = self._run_session(self.clf_sess, self.clf_model, x_tab, x_seq, x_ctx, st_idx, bs_idx)
        flood_prob = np.clip(flood_prob, 0.0, 1.0)
        is_alert = (flood_prob >= self.threshold).astype(np.int32)
        return level_pred, flood_prob, is_alert


def verify_dynamic_batches(scenario: str = "B") -> None:
    """Kiểm chứng tất cả file ONNX chạy ổn định với batch_size = 1, 17, 50, 128 trên CPU."""
    artifacts_dir = PROJECT_ROOT / "ml_dl" / "artifacts"
    with open(artifacts_dir / "thresholds_dl.yaml", "r", encoding="utf-8") as f:
        sc_cfg = yaml.safe_load(f)["scenarios"][scenario]
    with open(PROJECT_ROOT / sc_cfg["preprocess_path"], "r", encoding="utf-8") as f:
        prep = json.load(f)

    tab_dim = len(prep["tabular_features"])
    seq_dim = len(prep["past_seq_features"])
    ctx_dim = len(prep["context_features"])
    seq_len = int(prep["seq_len"])
    rng = np.random.default_rng(42)

    print(f"=== KIỂM CHỨNG DYNAMIC BATCH SIZE ONNX (CPU, Scenario {scenario}) ===")
    for m_type, m_cfg in sc_cfg["models"].items():
        for task_key in ("regression_onnx_path", "classification_onnx_path"):
            path = PROJECT_ROOT / m_cfg[task_key]
            sess = ort.InferenceSession(str(path), providers=["CPUExecutionProvider"])
            ok_sizes = []
            for bsz in (1, 17, 50, 128):
                st = np.zeros((bsz,), dtype=np.int64)
                bs = np.zeros((bsz,), dtype=np.int64)
                if m_type == "resmlp":
                    feed = {"x_tab": rng.standard_normal((bsz, tab_dim)).astype(np.float32), "station_idx": st, "basin_idx": bs}
                else:
                    feed = {
                        "x_seq": rng.standard_normal((bsz, seq_len, seq_dim)).astype(np.float32),
                        "x_ctx": rng.standard_normal((bsz, ctx_dim)).astype(np.float32),
                        "station_idx": st,
                        "basin_idx": bs,
                    }
                out = sess.run(["output"], feed)[0]
                assert out.shape[0] == bsz, f"Sai batch size: kỳ vọng {bsz}, nhận {out.shape}"
                ok_sizes.append(bsz)
            print(f"  [OK] {path.name:<30} | passed batch sizes = {ok_sizes}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", choices=["A", "B"], default="B")
    args = ap.parse_args()
    verify_dynamic_batches(args.scenario)