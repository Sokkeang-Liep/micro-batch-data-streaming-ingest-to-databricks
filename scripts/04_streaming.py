import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ["HADOOP_HOME"] = r"C:\hadoop-3.5.0"
os.environ["PATH"] = r"C:\hadoop-3.5.0\bin;" + os.environ["PATH"]


ROOT = Path(__file__).resolve().parents[1]
INPUT_DIR = ROOT / "data" / "stream_input"
INPUT_DIR.mkdir(parents=True, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("LiveSales")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# Take the column names and types from a real raw file
sample_file = ROOT / "data" / "raw" / "sales_day_01.csv"
schema = spark.read.csv(str(sample_file), header=True, inferSchema=True).schema
print("Columns:", schema.fieldNames())

sales = spark.readStream.schema(schema).option("header", True).csv(str(INPUT_DIR))

totals = (
    sales.filter((F.col("quantity") > 0) & F.col("unit_price").isNotNull())
    .groupBy("category")
    .agg(
        F.count("*").alias("transactions"),
        F.sum("quantity").alias("items_sold"),
        F.round(F.sum(F.col("quantity") * F.col("unit_price")), 2).alias("revenue"),
    )
)

query = (
    totals.writeStream
    .outputMode("complete")
    .format("console")
    .trigger(processingTime="3 seconds")
    .start()
)

print("Waiting for sales... press Ctrl+C to stop")
query.awaitTermination()