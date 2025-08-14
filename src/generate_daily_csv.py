import pandas as pd, numpy as np
from pathlib import Path
from datetime import datetime
RAW = Path("data/raw/csv"); RAW.mkdir(parents=True, exist_ok=True)
def make_day(dt: str, merchants=20, rows=5000, seed=7):
    np.random.seed(hash(dt) % (2**32) ^ seed)
    merchant_ids = np.random.choice(range(1, merchants+1), size=rows)
    amounts = np.round(np.random.lognormal(mean=3.5, sigma=0.6, size=rows), 2)
    types = np.where(np.random.rand(rows) < 0.9, "sale", "refund")
    txn_ids = [f"{dt.replace('-','')}-{i:06d}" for i in range(rows)]
    df = pd.DataFrame({
        "txn_id": txn_ids,
        "merchant_id": merchant_ids,
        "event_ts": pd.date_range(dt+" 08:00:00", periods=rows, freq="s"),
        "amount": np.where(types=="refund", -amounts, amounts),
        "source": "csv",
        "ingested_at": datetime.utcnow(),
    })
    out = RAW / f"transactions_{dt}.csv"
    df.to_csv(out, index=False); print(f"Wrote {out}")
if __name__ == "__main__":
    for d in ["2025-07-30","2025-07-31","2025-08-01"]:
        make_day(d)
