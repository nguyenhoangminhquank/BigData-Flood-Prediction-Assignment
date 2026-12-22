import argparse
import matplotlib.pyplot as plt
import pandas as pd

from ml_dl.config import REPORTS_DIR


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", default="silver")
    ap.add_argument("--noise", type=int, default=0)
    args = ap.parse_args()

    tag_b = f"{args.source}_scB_noise{args.noise}"
    tag_a = f"{args.source}_scA_noise0"
    fig_dir = REPORTS_DIR / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)

    # 1. Thực tế vs. Dự báo DL + Dải phân vị P10–P90 của TFT (trạm ASIA_0009, H2 2024)
    sp_path = REPORTS_DIR / f"dl_sample_ASIA_0009_{tag_b}.csv"
    if sp_path.exists():
        sp = pd.read_csv(sp_path, parse_dates=["target_event_time"])
        sp = sp[sp["target_event_time"] >= "2024-06-01"].sort_values("target_event_time")

        plt.figure(figsize=(12.5, 5.0))
        if {"TFT_P10", "TFT_P90"}.issubset(sp.columns):
            plt.fill_between(
                sp["target_event_time"],
                sp["TFT_P10"],
                sp["TFT_P90"],
                color="#ff7f0e",
                alpha=0.22,
                label="TFT 80% Prediction Interval (P10–P90)",
            )
        plt.plot(sp["target_event_time"], sp["target_level_next"], label="Actual (river_level_m)", color="#1f77b4", linewidth=1.8)
        if "resmlp_pred" in sp.columns:
            plt.plot(sp["target_event_time"], sp["resmlp_pred"], label="ResidualMLP+Emb (Scenario B)", color="#d62728", linewidth=1.3, alpha=0.9)
        if "TFT_P50" in sp.columns:
            plt.plot(sp["target_event_time"], sp["TFT_P50"], label="TFT P50 (Scenario B)", color="#ff7f0e", linestyle="--", linewidth=1.3, alpha=0.9)

        plt.title(f"ASIA_0009 — Deep Learning Forecasts & TFT P10–P90 Band (H2 2024, {tag_b})")
        plt.xlabel("Date (UTC)")
        plt.ylabel("River Level (m)")
        plt.grid(alpha=0.3)
        plt.legend()
        plt.tight_layout()
        plt.savefig(fig_dir / f"dl_sample_ASIA_0009_{tag_b}.png", dpi=150)
        plt.close()

    # 2. Đường cong Precision-Recall (Scenario A vs B — Validation)
    pr_b_path = REPORTS_DIR / f"dl_pr_curves_{tag_b}.csv"
    pr_a_path = REPORTS_DIR / f"dl_pr_curves_{tag_a}.csv"
    clf_b_path = REPORTS_DIR / f"dl_classification_{tag_b}.csv"
    clf_a_path = REPORTS_DIR / f"dl_classification_{tag_a}.csv"

    if pr_b_path.exists() and clf_b_path.exists():
        pairs = []
        if pr_a_path.exists() and clf_a_path.exists():
            pairs.append(("A", pd.read_csv(pr_a_path), pd.read_csv(clf_a_path)))
        pairs.append(("B", pd.read_csv(pr_b_path), pd.read_csv(clf_b_path)))

        fig, axes = plt.subplots(1, len(pairs), figsize=(6.2 * len(pairs), 5), sharey=True)
        if len(pairs) == 1:
            axes = [axes]
        for ax, (sc, pr_df, clf_df) in zip(axes, pairs):
            val_clf = clf_df[clf_df["Split"] == "Val"]
            for m_name, grp in pr_df.groupby("Model"):
                row = val_clf[val_clf["Model"] == m_name].iloc[0]
                ax.plot(grp["Recall"], grp["Precision"], label=f"{m_name} (PR-AUC={row['PR_AUC']:.3f})")
                ax.scatter([row["Recall_POD"]], [row["Precision"]], s=50, zorder=5)
            ax.axvline(0.90, color="gray", linestyle="--", linewidth=1, label="Target Recall = 0.90")
            ax.set_title(f"DL Precision-Recall Curve — Scenario {sc} (Validation)")
            ax.set_xlabel("Recall (POD)")
            ax.grid(alpha=0.3)
            ax.legend(loc="lower left", fontsize=8)
        axes[0].set_ylabel("Precision")
        plt.tight_layout()
        plt.savefig(fig_dir / f"dl_pr_curves_{tag_b}.png", dpi=150)
        plt.close()

    # 3. Trọng số Variable Selection Network (VSN) của TFT
    vsn_path = REPORTS_DIR / f"dl_tft_vsn_weights_{tag_b}.csv"
    if vsn_path.exists():
        vsn = pd.read_csv(vsn_path)
        fig, axes = plt.subplots(1, 2, figsize=(12, 4.5))
        for ax, (task, title) in zip(axes, [("reg", "TFT Variable Weights — Regression"), ("clf", "TFT Variable Weights — Classification")]):
            sub = vsn[vsn["Task"] == task].copy()
            sub["Label"] = sub["Group"] + ": " + sub["Feature"]
            sub = sub.sort_values("Weight", ascending=True)
            colors = ["#1f77b4" if g == "past_seq" else "#d62728" for g in sub["Group"]]
            ax.barh(sub["Label"], sub["Weight"], color=colors)
            ax.set_title(title, fontsize=10)
            ax.set_xlabel("Mean VSN Weight")
            ax.grid(axis="x", alpha=0.3)
        plt.tight_layout()
        plt.savefig(fig_dir / f"dl_tft_vsn_{tag_b}.png", dpi=150)
        plt.close()

    print(f"Đã xuất biểu đồ DL tại: {fig_dir}")


if __name__ == "__main__":
    main()