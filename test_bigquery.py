import os
from google.cloud import bigquery
from dotenv import load_dotenv

load_dotenv()

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")

client = bigquery.Client(project=os.getenv("PROJECT_ID"))

datasets = list(client.list_datasets())
if datasets:
    print("Datasets:")
    for dataset in datasets:
        print(f"- {dataset.dataset_id}")
else:
    print("No datasets found.")
