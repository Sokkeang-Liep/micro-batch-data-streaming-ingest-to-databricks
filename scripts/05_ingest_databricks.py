import os
from pathlib import Path
from databricks import sql
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ["HADOOP_HOME"] = r"C:\hadoop-3.5.0"
os.environ["PATH"] = r"C:\hadoop-3.5.0\bin;" + os.environ["PATH"]

# 1. Databricks Connection Settings
SERVER_HOSTNAME =  "YOUR SERVER NAME"
HTTP_PATH =   "YOUR HHTP_PATH_DATABRICK"            
ACCESS_TOKEN =  "YOU ACCESS TOKEN CREATED"

#Project Directory Configuration
ROOT = Path(__file__).resolve().parents[1]

#Get new data spark must read 
INPUT_DIR = ROOT / "data" / "stream_input"

#Store Streaming Progress, File read or Batch that processed 
CHECKPOINT_DIR = ROOT / "data" / "checkpoint_databricks"


spark = (
    SparkSession.builder
    .appName("DatabricksIngestion")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# Read schema from the sample raw file
sample_file = ROOT / "data" / "raw" / "sales_day_01.csv"
schema = spark.read.csv(
    str(sample_file), 
    header=True, 
    inferSchema=True).schema

# Stream new files from stream_input
sales_stream = (
    spark.readStream
    .schema(schema)
    .option("header", True)
    .csv(str(INPUT_DIR))
)

# Clean invalid rows before loading into the warehouse
clean_sales = sales_stream.filter(
    (F.col("quantity") > 0) & F.col("unit_price").isNotNull()
)

def write_batch_to_databricks(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    rows = batch_df.collect()
    # Combine all 100 rows into ONE SQL INSERT statement (1 network call instead of 100)
    values = []
    for r in rows:
        t_id = str(r.transaction_id).replace("'", "''")
        t_date = str(r.transaction_date).replace("'", "''")
        t_time = str(r.transaction_time).replace("'", "''")
        prod = str(r.product).replace("'", "''")
        cat = str(r.category).replace("'", "''")
        pay = str(r.payment_method).replace("'", "''")
        city = str(r.city).replace("'", "''")
        cust = str(r.customer_id).replace("'", "''")
        values.append(
            f"('{t_id}', '{t_date}', '{t_time}', '{prod}', '{cat}', "
            f"{int(r.quantity)}, {float(r.unit_price)}, '{pay}', '{city}', '{cust}')"
        )

    insert_sql = f"INSERT INTO default.live_sales_warehouse VALUES {', '.join(values)}"

    with sql.connect(
        server_hostname=SERVER_HOSTNAME,
        http_path=HTTP_PATH,
        access_token=ACCESS_TOKEN
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(insert_sql)

    print(f"Batch {batch_id}: Ingested {len(rows)} rows into Databricks Warehouse.", flush=True)

query = (
    clean_sales.writeStream
    .foreachBatch(write_batch_to_databricks)
    .option("checkpointLocation", str(CHECKPOINT_DIR))
    .trigger(processingTime="3 seconds")
    .start()
)

print("Streaming ingestion to Databricks started... press Ctrl+C to stop")
query.awaitTermination()