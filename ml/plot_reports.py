import argparse
import matplotlib.pyplot as plt
import pandas as pd

from ml.config import REPORTS_DIR


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tag", type=str, default="raw_noise0")
    args = parser.parse_args()

    fig_dir = REPORTS_DIR / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)

    # 1. Đường cong Precision-Recall (Validation)
    pr_df = pd.read_csv(REPORTS_DIR / f"stage2_pr_curves_{args.tag}.csv")
    clf_df = pd.read_csv(REPORTS_DIR / f"stage2_classification_{args.tag}.csv")
    val_clf = clf_df[clf_df["Split"] == "Val"]

    fig, axes = plt.subplots(1, 2, figsize=(12, 5), sharey=True)
    for ax, sc in zip(axes, ["A", "B"]):
        sub = pr_df[pr_df["Scenario"] == sc]
        for m_name, grp in sub.groupby("Model"):
            row = val_clf[(val_clf["Scenario"] == sc) & (val_clf["Model"] == m_name)].iloc[0]
            ax.plot(grp["Recall"], grp["Precision"], label=f"{m_name} (PR-AUC={row['PR_AUC']:.3f})")
            ax.scatter([row["Recall_POD"]], [row["Precision"]], s=55, zorder=5)
        ax.axvline(0.90, color="gray", linestyle="--", linewidth=1, label="Target Recall = 0.90")
        ax.set_title(f"Precision-Recall Curve — Scenario {sc} (Validation)")
        ax.set_xlabel("Recall (POD)")
        ax.grid(alpha=0.3)
        ax.legend(loc="lower left", fontsize=8)
    axes[0].set_ylabel("Precision")
    plt.tight_layout()
    plt.savefig(fig_dir / f"pr_curves_{args.tag}.png", dpi=150)
    plt.close()

    # 2. Feature Importance — Kịch bản B (GBT & Random Forest)
    exp_df = pd.read_csv(REPORTS_DIR / f"stage2_explainability_{args.tag}.csv")
    imp_b = exp_df[(exp_df["Scenario"] == "B") & (exp_df["MetricType"] == "importance")]

    fig, axes = plt.subplots(1, 2, figsize=(12, 5))
    for ax, m_name in zip(axes, ["GBTRegressor", "RandomForestClassifier"]):
        sub = imp_b[imp_b["Model"] == m_name].sort_values("Value", ascending=True)
        ax.barh(sub["Feature"], sub["Value"])
        ax.set_title(f"Feature Importance — {m_name} (Scenario B)", fontsize=10)
        ax.set_xlabel("Importance")
        ax.grid(axis="x", alpha=0.3)
    plt.tight_layout()
    plt.savefig(fig_dir / f"feature_importance_{args.tag}.png", dpi=150)
    plt.close()

    # 3. Thực tế vs Dự báo (trạm ASIA_0009, năm 2024)
    sample_path = REPORTS_DIR / f"stage2_sample_ASIA_0009_{args.tag}.csv"
    if sample_path.exists():
        sp = pd.read_csv(sample_path, parse_dates=["target_event_time"])
        sp_2024 = sp[sp["target_event_time"] >= "2024-06-01"].sort_values("target_event_time")

        plt.figure(figsize=(12, 4.8))

        if "model" in sp_2024.columns:
            lr_b = sp_2024[(sp_2024["scenario"] == "B") & (sp_2024["model"] == "LinearRegression")]
            gbt_b = sp_2024[(sp_2024["scenario"] == "B") & (sp_2024["model"] == "GBTRegressor")]
            gbt_a = sp_2024[(sp_2024["scenario"] == "A") & (sp_2024["model"] == "GBTRegressor")]

            actual_df = lr_b if not lr_b.empty else gbt_b
            plt.plot(
                actual_df["target_event_time"],
                actual_df["target_level_next"],
                label="Actual (river_level_m)",
                color="#1f77b4",
                linewidth=1.8,
            )
            if not lr_b.empty:
                plt.plot(
                    lr_b["target_event_time"],
                    lr_b["level_pred"],
                    label="LinearRegression Pred (Scenario B)",
                    color="#d62728",
                    linewidth=1.4,
                    alpha=0.85,
                )
            if not gbt_b.empty:
                plt.plot(
                    gbt_b["target_event_time"],
                    gbt_b["level_pred"],
                    label="GBTRegressor Pred (Scenario B)",
                    color="#ff7f0e",
                    linewidth=1.4,
                    alpha=0.85,
                )
            if not gbt_a.empty:
                plt.plot(
                    gbt_a["target_event_time"],
                    gbt_a["level_pred"],
                    label="GBTRegressor Pred (Scenario A)",
                    color="#2ca02c",
                    linestyle="--",
                    linewidth=1.2,
                    alpha=0.75,
                )
        else:
            # Tương thích ngược với file CSV cũ chưa có cột `model`
            sc_a = sp_2024[sp_2024["scenario"] == "A"]
            sc_b = sp_2024[sp_2024["scenario"] == "B"]
            plt.plot(sc_b["target_event_time"], sc_b["target_level_next"], label="Actual (river_level_m)", linewidth=1.6)
            plt.plot(sc_b["target_event_time"], sc_b["level_pred"], label="GBT Pred (Scenario B)", alpha=0.85)
            plt.plot(sc_a["target_event_time"], sc_a["level_pred"], label="GBT Pred (Scenario A)", linestyle="--", alpha=0.75)

        plt.title("ASIA_0009 — Actual vs. Predicted Water Level (H2 2024, Test Set)")
        plt.xlabel("Date (UTC)")
        plt.ylabel("River Level (m)")
        plt.grid(alpha=0.3)
        plt.legend()
        plt.tight_layout()
        plt.savefig(fig_dir / f"sample_pred_ASIA_0009_{args.tag}.png", dpi=150)
        plt.close()

    print(f"Đã xuất biểu đồ tại: {fig_dir}")


if __name__ == "__main__":
    main()