import pandas as pd
from google.cloud import bigquery
from datetime import datetime
import os

# -----------------------------
# CONFIGURATION
# -----------------------------
PROJECT_ID = "dataupdate-pipeline"
DATASET_ID = "dataupdate-pipeline.analytics"
TABLE_ID = "transactions"
RAW_DATA_PATH = "data/raw/csv"
PROCESSED_DATA_PATH = "dataupdate-pipeline.analytics.transctions"

# -----------------------------
# STEP 1: EXTRACT
# -----------------------------
def extract_data():
    print("📥 Extracting CSV data...")
    all_files = [f for f in os.listdir(RAW_DATA_PATH) if f.endswith('.csv')]

    if not all_files:
        print("⚠ No CSV files found in", RAW_DATA_PATH)
        return None

    df_list = []
    for file in all_files:
        file_path = os.path.join(RAW_DATA_PATH, file)
        df_list.append(pd.read_csv(file_path))

    df = pd.concat(df_list, ignore_index=True)
    print(f"✅ Extracted {len(df)} rows from {len(all_files)} file(s)")
    return df

# -----------------------------
# STEP 2: TRANSFORM
# -----------------------------
def transform_data(df):
    print("🔄 Transforming data...")
    df["transaction_date"] = pd.to_datetime(df["transaction_date"])
    df["amount"] = df["amount"].astype(float)
    df["load_timestamp"] = datetime.utcnow()
    print("✅ Transformation complete")
    return df

# -----------------------------
# STEP 3: LOAD
# -----------------------------
def load_to_bigquery(df):
    print("🚀 Loading data to BigQuery...")
    client = bigquery.Client(project=PROJECT_ID)

    table_ref = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}"
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND"
    )

    job = client.load_table_from_dataframe(df, table_ref, job_config=job_config)
    job.result()
    print(f"✅ Loaded {len(df)} rows into {table_ref}")

# -----------------------------
# MAIN EXECUTION
# -----------------------------
if __name__ == "__main__":
    data = extract_data()
    if data is not None:
        transformed_data = transform_data(data)
        load_to_bigquery(transformed_data)
