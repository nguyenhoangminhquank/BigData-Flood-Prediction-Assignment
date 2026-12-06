"""
Producer: phát lại dữ liệu cảm biến nhiễu vào Kafka (bước 7, TV1).

Chạy trên máy (venv), từ thư mục gốc dự án:
    python producer/producer.py --topic sandbox --start 2022-01-01 --end 2022-01-03      # chạy thử
    python producer/producer.py                                                          # chạy thật vào sensor-raw

Mỗi "ngày giả lập": gửi 50 bản tin (1 bản tin/trạm), key = station_id, rồi chờ theo --days-per-sec.
"""
import argparse
import json
import time
from datetime import datetime, timezone

import pandas as pd
from confluent_kafka import Producer
from jsonschema import Draft202012Validator

READINGS = "data/noisy/v1/readings.parquet"
SCHEMA = "common/schemas/sensor_raw.v1.json"

stats = {"sent": 0, "failed": 0, "invalid": 0}


def now_iso_ms():
    """Thời điểm hiện tại theo UTC, dạng 2026-12-06T15:30:00.123Z."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def to_message(row):
    """Một dòng Parquet -> bản tin đúng CONTRACT mục 3 (NaN -> None, tức null trong JSON)."""
    def num(x):
        return None if pd.isna(x) else float(x)

    return {
        "message_id": row.message_id,
        "schema_version": 1,
        "station_id": row.station_id,
        "event_time": row.event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sent_at": now_iso_ms(),
        "rainfall_mm": float(row.rainfall_mm),
        "rainfall_forecast_next": num(row.rainfall_forecast_next),
        "soil_moisture_percent": float(row.soil_moisture_percent),
        "monsoon_season": int(row.monsoon_season),
        "water_level_m": num(row.water_level_m),
    }


def on_delivery(err, msg):
    """Kafka gọi hàm này khi broker xác nhận (hoặc từ chối) từng bản tin."""
    if err is None:
        stats["sent"] += 1
    else:
        stats["failed"] += 1
        print(f"[LỖI GỬI] key={msg.key()}: {err}")


def main():
    ap = argparse.ArgumentParser(description="Phát lại dữ liệu cảm biến nhiễu vào Kafka")
    ap.add_argument("--bootstrap", default="localhost:9094")
    ap.add_argument("--topic", default="sensor-raw")
    ap.add_argument("--readings", default=READINGS)
    ap.add_argument("--start", default="2021-12-25", help="ngày bắt đầu (gồm 7 ngày làm nóng trước 2022)")
    ap.add_argument("--end", default="2024-12-31")
    ap.add_argument("--days-per-sec", type=float, default=1.0, help="số ngày giả lập gửi mỗi giây")
    args = ap.parse_args()

    # 1. Đọc dữ liệu trong khoảng ngày cần phát
    df = pd.read_parquet(args.readings)
    start = pd.Timestamp(args.start, tz="UTC")
    end = pd.Timestamp(args.end, tz="UTC")
    df = df[(df["event_time"] >= start) & (df["event_time"] <= end)].sort_values(["event_time", "station_id"])
    days = df["event_time"].nunique()
    print(f"Phát {len(df):,} bản tin, {days} ngày ({args.start} -> {args.end}) vào topic '{args.topic}', "
          f"{args.days_per_sec} ngày/giây (~{days / args.days_per_sec / 60:.1f} phút)")

    # 2. Chuẩn bị schema và producer
    with open(SCHEMA, encoding="utf-8") as f:
        validator = Draft202012Validator(json.load(f))
    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": "all",                  # chờ broker ghi xong mới tính là thành công
        "enable.idempotence": True,     # gửi lại khi lỗi mạng không tạo bản tin trùng trong Kafka
        "linger.ms": 20,                # gom bản tin thành lô nhỏ để gửi
    })

    # 3. Gửi từng ngày
    interval = 1.0 / args.days_per_sec
    try:
        for i, (day, group) in enumerate(df.groupby("event_time", sort=True), start=1):
            t0 = time.monotonic()
            for row in group.itertuples(index=False):
                msg = to_message(row)
                errors = [e.message for e in validator.iter_errors(msg)]
                if errors:                                  # sai schema: báo lỗi, không gửi
                    stats["invalid"] += 1
                    print(f"[SAI SCHEMA] {msg['message_id']}: {errors}")
                    continue
                producer.produce(args.topic, key=row.station_id,
                                 value=json.dumps(msg, allow_nan=False), on_delivery=on_delivery)
            producer.poll(0)                                # xử lý các xác nhận đã về

            if i % 30 == 0 or i == days:
                print(f"  ngày {i}/{days} ({day:%Y-%m-%d}) | đã xác nhận {stats['sent']:,} | "
                      f"lỗi gửi {stats['failed']} | sai schema {stats['invalid']}")
            time.sleep(max(0.0, interval - (time.monotonic() - t0)))
    except KeyboardInterrupt:
        print("\nDừng theo yêu cầu (Ctrl+C), đang gửi nốt các bản tin trong hàng đợi...")
    finally:
        remaining = producer.flush(30)                      # chờ tối đa 30 giây
        print(f"\nKết thúc: xác nhận {stats['sent']:,} | lỗi gửi {stats['failed']} | "
              f"sai schema {stats['invalid']} | còn trong hàng đợi {remaining}")


if __name__ == "__main__":
    main()