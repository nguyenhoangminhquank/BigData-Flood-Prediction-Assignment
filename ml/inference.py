import os
import sys
from pathlib import Path
from typing import Dict, Iterable, Sequence, Tuple

import yaml
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.types import DoubleType, IntegerType

TS_FMT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"

# Đảm bảo import được gói `ml` khi chạy qua `spark-submit /opt/app/ml/...`
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def resolve_artifacts_root(artifacts_dir: Path = None) -> Path:
    """Ưu tiên ml/artifacts; dự phòng data/models nếu hạ tầng thay đổi."""
    if artifacts_dir is not None:
        return Path(artifacts_dir)
    primary = PROJECT_ROOT / "ml" / "artifacts"
    if (primary / "thresholds.yaml").exists():
        return primary
    fallback = PROJECT_ROOT / "data" / "models"
    if (fallback / "thresholds.yaml").exists():
        return fallback
    raise FileNotFoundError(
        f"Không tìm thấy thresholds.yaml tại {primary} hoặc {fallback}"
    )


def compute_gold_features(
    df: DataFrame,
    level_col: str = "level_filtered",
) -> DataFrame:
    """
    Tính bộ đặc trưng chuẩn đầu vào cho PipelineModel từ DataFrame tầng Silver (hoặc lịch sử gộp micro-batch).
    Yêu cầu đầu vào có: station_id, event_time (TIMESTAMP UTC), rainfall_mm, soil_moisture_percent,
    cột mực nước `level_col`, và (tùy chọn cho Kịch bản B) rainfall_forecast_next, monsoon_season.
    """
    w_order = Window.partitionBy("station_id").orderBy("event_time")
    w_3d = w_order.rowsBetween(-2, 0)
    w_7d = w_order.rowsBetween(-6, 0)

    out = (
        df.withColumn("level_t", F.col(level_col).cast(DoubleType()))
          .withColumn("level_lag_1", F.lag("level_t", 1).over(w_order))
          .withColumn("rain_lag_1", F.lag("rainfall_mm", 1).over(w_order))
          .withColumn("rain_lag_2", F.lag("rainfall_mm", 2).over(w_order))
          .withColumn("rain_sum_3d", F.sum("rainfall_mm").over(w_3d))
          .withColumn("rain_sum_7d", F.sum("rainfall_mm").over(w_7d))
          .withColumn("month", F.month("event_time").cast(IntegerType()))
    )

    # Nếu luồng không gửi kèm monsoon_season, tự suy ra chính xác theo kết quả Chặng 1 (tháng 6..10)
    if "monsoon_season" not in out.columns:
        out = out.withColumn(
            "monsoon_season",
            F.when(F.col("month").between(6, 10), F.lit(1)).otherwise(F.lit(0)),
        )

    return out


class FloodPredictor:
    """Nạp sẵn PipelineModel (Hồi quy + Phân loại) và ngưỡng cảnh báo cho Kịch bản A, B."""

    def __init__(self, artifacts_dir: Path = None, scenarios: Sequence[str] = ("A", "B")):
        self.artifacts_dir = resolve_artifacts_root(artifacts_dir)
        config_path = self.artifacts_dir / "thresholds.yaml"
        with open(config_path, "r", encoding="utf-8") as f:
            self.config = yaml.safe_load(f)

        self.scenarios = tuple(scenarios)
        self.reg_models: Dict[str, PipelineModel] = {}
        self.clf_models: Dict[str, PipelineModel] = {}
        self.thresholds: Dict[str, float] = {}
        self.features: Dict[str, list] = {}

        for sc in self.scenarios:
            sc_cfg = self.config["scenarios"][sc]
            reg_path = PROJECT_ROOT / sc_cfg["regression_model_path"]
            clf_path = PROJECT_ROOT / sc_cfg["classification_model_path"]

            self.reg_models[sc] = PipelineModel.load(str(reg_path))
            self.clf_models[sc] = PipelineModel.load(str(clf_path))
            self.thresholds[sc] = float(sc_cfg["alert_threshold"])
            self.features[sc] = list(sc_cfg["features"])

    def predict(
        self,
        features_df: DataFrame,
        scenarios: Sequence[str] = None,
        alert_scenarios: Sequence[str] = ("B",),
    ) -> Tuple[DataFrame, DataFrame]:
        """
        Chạy dự đoán trên DataFrame đã có đặc trưng tại ngày t.
        Trả về cặp (predictions_df, alerts_df) với:
          - event_time đã dịch sang NGÀY ĐƯỢC DỰ BÁO (t+1) đúng CONTRACT.md mục 4.1 & 8.1.
          - flood_prob được kẹp chặt trong [0.0, 1.0] đúng ràng buộc CHECK của PostgreSQL.
          - alerts_df chỉ gồm các kịch bản trong `alert_scenarios` (mặc định chỉ B, CONTRACT mục 4.1).
        """
        active_scenarios = tuple(scenarios) if scenarios else self.scenarios
        pred_parts = []
        alert_parts = []

        for sc in active_scenarios:
            feat_cols = self.features[sc]
            df_sc = features_df

            # Kịch bản B bỏ qua dòng cuối chuỗi nếu không có rainfall_forecast_next
            if "rainfall_forecast_next" in feat_cols:
                if "rainfall_forecast_next" not in df_sc.columns:
                    continue
                df_sc = df_sc.filter(F.col("rainfall_forecast_next").isNotNull())

            for col_name in feat_cols:
                df_sc = df_sc.withColumn(col_name, F.col(col_name).cast(DoubleType()))

            # 1. Hồi quy mực nước t+1
            reg_out = self.reg_models[sc].transform(df_sc)
            drop_tmp = [c for c in reg_out.columns if c.endswith("__imp") or c == "features"]
            reg_out = reg_out.drop(*drop_tmp)

            # 2. Phân loại xác suất ngập t+1
            clf_out = self.clf_models[sc].transform(reg_out)
            prob_expr = F.least(
                F.lit(1.0),
                F.greatest(F.lit(0.0), vector_to_array(F.col("probability")).getItem(1)),
            )
            thresh = self.thresholds[sc]

            target_ts = F.expr("event_time + INTERVAL 1 DAY")
            base_cols = [
                F.col("station_id"),
                target_ts.alias("event_time"),
                F.lit(sc).alias("scenario"),
                F.col("level_pred").cast(DoubleType()).alias("level_pred"),
                prob_expr.cast(DoubleType()).alias("flood_prob"),
            ]
            if "basin" in clf_out.columns:
                base_cols.append(F.col("basin"))

            sc_preds = clf_out.select(*base_cols)
            pred_parts.append(sc_preds)

            if sc in alert_scenarios:          # CONTRACT 4.1: chỉ phát cảnh báo kịch bản B
                alert_parts.append(
                    sc_preds.filter(F.col("flood_prob") >= F.lit(thresh))
                            .withColumn("threshold", F.lit(thresh).cast(DoubleType()))
                            .select("station_id", "event_time", "scenario", "flood_prob", "threshold")
                )

        if not pred_parts:
            raise ValueError("Không có kịch bản nào chạy được do thiếu cột đầu vào.")

        predictions_df = pred_parts[0]
        for p in pred_parts[1:]:
            predictions_df = predictions_df.unionByName(p)

        if alert_parts:
            alerts_df = alert_parts[0]
            for a in alert_parts[1:]:
                alerts_df = alerts_df.unionByName(a)
        else:   # không kịch bản nào được phát cảnh báo: trả DataFrame rỗng, đúng 5 cột
            alerts_df = (predictions_df.limit(0)
                         .withColumn("threshold", F.lit(None).cast(DoubleType()))
                         .select("station_id", "event_time", "scenario", "flood_prob", "threshold"))

        return predictions_df, alerts_df
def get_pg_config_from_env(host: str = "postgres", port: int = 5432) -> Dict[str, object]:
    """Đọc cấu hình kết nối PostgreSQL từ biến môi trường (chạy ở Driver)."""
    return {
        "host": host,
        "port": port,
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }


def write_predictions_to_pg(predictions_df: DataFrame, pg_config: Dict[str, object]) -> None:
    """Ghi idempotent vào bảng `predictions` (ON CONFLICT DO NOTHING)."""
    sql = """
        INSERT INTO predictions (station_id, event_time, scenario, level_pred, flood_prob)
        VALUES %s
        ON CONFLICT (station_id, event_time, scenario) DO NOTHING
    """
    target_df = predictions_df.select(
        "station_id", F.date_format("event_time", TS_FMT).alias("event_time"),
        "scenario", "level_pred", "flood_prob")

    def _insert_partition(rows: Iterable) -> None:
        batch = [(r.station_id, r.event_time, r.scenario, r.level_pred, r.flood_prob) for r in rows]
        if not batch:
            return
        import psycopg2
        from psycopg2.extras import execute_values

        conn = psycopg2.connect(**pg_config)
        try:
            with conn.cursor() as cur:
                execute_values(cur, sql, batch, page_size=500)
            conn.commit()
        finally:
            conn.close()

    target_df.foreachPartition(_insert_partition)


def write_alerts_to_pg(alerts_df: DataFrame, pg_config: Dict[str, object]) -> None:
    """Ghi idempotent vào bảng `flood_alerts` (ON CONFLICT DO NOTHING)."""
    sql = """
        INSERT INTO flood_alerts (station_id, event_time, scenario, flood_prob, threshold)
        VALUES %s
        ON CONFLICT (station_id, event_time, scenario) DO NOTHING
    """
    target_df = alerts_df.select(
        "station_id", F.date_format("event_time", TS_FMT).alias("event_time"),
        "scenario", "flood_prob", "threshold")

    def _insert_partition(rows: Iterable) -> None:
        batch = [(r.station_id, r.event_time, r.scenario, r.flood_prob, r.threshold) for r in rows]
        if not batch:
            return
        import psycopg2
        from psycopg2.extras import execute_values

        conn = psycopg2.connect(**pg_config)
        try:
            with conn.cursor() as cur:
                execute_values(cur, sql, batch, page_size=500)
            conn.commit()
        finally:
            conn.close()

    target_df.foreachPartition(_insert_partition)


def format_alerts_for_kafka(alerts_df: DataFrame) -> DataFrame:
    """
    Đóng gói bản tin JSON chuẩn CONTRACT.md mục 4.1 cho topic `flood-alerts`.
    Key = station_id (bắt buộc theo CONTRACT.md mục 4).
    """
    payload = F.struct(
        F.col("station_id").alias("station_id"),
        F.date_format(F.col("event_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("event_time"),
        F.col("scenario").alias("scenario"),
        F.round(F.col("flood_prob"), 6).alias("flood_prob"),
        F.round(F.col("threshold"), 6).alias("threshold"),
        F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("created_at"),
    )
    return alerts_df.select(
        F.col("station_id").cast("string").alias("key"),
        F.to_json(payload).alias("value"),
    )


def write_alerts_to_kafka(
    alerts_df: DataFrame,
    bootstrap_servers: str = "kafka:9092",
    topic: str = "flood-alerts",
) -> None:
    """Đẩy cảnh báo sang Kafka (mặc định topic `flood-alerts`; dùng `sandbox` khi test)."""
    kafka_df = format_alerts_for_kafka(alerts_df)
    (
        kafka_df.write
                .format("kafka")
                .option("kafka.bootstrap.servers", bootstrap_servers)
                .option("topic", topic)
                .save()
    )