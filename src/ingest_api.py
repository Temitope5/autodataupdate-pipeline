import pandas as pd
from pathlib import Path
from datetime import datetime

RAW_API = Path("data/raw/api")
RAW_API.mkdir(parents=True, exist_ok=True)

def write_snapshot(dt: str):
    df = pd.DataFrame([
        {
            "txn_id": f"{dt.replace('-', '')}-000123",
            "merchant_id": 3,
            "event_ts": f"{dt} 12:30:01",
            "amount": 199.99,
            "source": "api",
            "ingested_at": datetime.utcnow()
        },
        {
            "txn_id": f"{dt.replace('-', '')}-000987",
            "merchant_id": 10,
            "event_ts": f"{dt} 10:10:05",
            "amount": -49.90,
            "source": "api",
            "ingested_at": datetime.utcnow()
        }
    ])

    # ✅ Convert timestamps to milliseconds precision to avoid Spark errors
    for col in ["event_ts", "ingested_at"]:
        df[col] = pd.to_datetime(df[col]).dt.floor("ms")

    out = RAW_API / f"snapshot_{dt}.parquet"
    df.to_parquet(out, index=False)
    print(f"Wrote {out}")

if __name__ == "__main__":
    write_snapshot("2025-08-01")
