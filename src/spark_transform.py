from pyspark.sql import SparkSession, functions as F, Window

spark = (SparkSession.builder
         .appName("transactions-clean")
         .config("spark.sql.adaptive.enabled", "true")
         .getOrCreate())

RAW_CSV = "data/raw/csv/*.csv"
RAW_API = "data/raw/api/*.parquet"
OUT = "data/processed/transactions"

# --- CSV Source ---
csv_df = spark.read.option("header", True).csv(RAW_CSV)
csv_df = (csv_df
  .withColumn("merchant_id", F.col("merchant_id").cast("int"))
  .withColumn("amount", F.col("amount").cast("double"))
  .withColumn("event_ts", F.to_timestamp("event_ts"))
  .withColumn("ingested_at", F.to_timestamp("ingested_at"))
  .withColumn("source", F.lit("csv")))

# --- API (Parquet) Source ---
api_df = spark.read.parquet(RAW_API)
api_df = (api_df
  .withColumn("merchant_id", F.col("merchant_id").cast("int"))
  .withColumn("amount", F.col("amount").cast("double"))
  .withColumn("event_ts", F.to_timestamp("event_ts"))
  .withColumn("ingested_at", F.to_timestamp("ingested_at"))
  .withColumn("source", F.lit("api")))

# ✅ Debug: print schemas to confirm timestamps are now TIMESTAMP(MILLIS)
print("CSV schema:")
csv_df.printSchema()
print("API schema:")
api_df.printSchema()

# --- Merge & Deduplicate ---
df = (csv_df.select("txn_id","merchant_id","event_ts","amount","source","ingested_at")
      .unionByName(api_df.select("txn_id","merchant_id","event_ts","amount","source","ingested_at")))

df = df.withColumn("dt", F.to_date("event_ts"))

# Keep latest record per txn_id
w = Window.partitionBy("txn_id").orderBy(F.col("ingested_at").desc_nulls_last())
df_latest = df.withColumn("rn", F.row_number().over(w)).where("rn=1").drop("rn")

# --- Write Output ---
(df_latest
 .repartition("dt")
 .write.mode("overwrite")
 .partitionBy("dt")
 .parquet(OUT))

print(f"Wrote parquet to {OUT}")
spark.stop()
