import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Make Spark use the same Python as your .venv
os.environ["HADOOP_HOME"] = r"C:\hadoop-3.5.0"
os.environ["PATH"] = r"C:\hadoop-3.5.0\bin;" + os.environ["PATH"]


# This file is in ensure_setup/Spark_Batch_Processing/scripts/
PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
OUTPUT_DIR = PROJECT_ROOT / "data" / "processed" / "spark_output"


def main():
    files = sorted(str(p) for p in RAW_DIR.glob("sales_day_*.csv"))
    if not files:
        sys.exit(f"No CSV files found in {RAW_DIR}")

    spark = (
        SparkSession.builder
        .appName("DailySalesBatch")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        # 1. Extract: read all days at once
        df = spark.read.csv(files, header=True, inferSchema=True)
        print("Schema:")
        df.printSchema()

        # 2. Transform: drop empty rows and exact duplicates, record the source file
        clean = (
            df.dropna(how="all")
            .dropDuplicates()
            .withColumn(
                "source_file",
                F.regexp_extract(F.input_file_name(), r"([^/]+)\.csv$", 1),
            )
        )

        print("Sample rows:")
        clean.show(10, truncate=False)

        print("Rows per file:")
        clean.groupBy("source_file").count().orderBy("source_file").show()

        print("Summary statistics:")
        clean.describe().show()

        # 3. Load: save as Parquet, one folder per day
        clean.write.mode("overwrite").partitionBy("source_file").parquet(str(OUTPUT_DIR))
        print(f"Saved to {OUTPUT_DIR}")
        
        # 4. Report: one readable row per day and category
        report = (
            clean.filter((F.col("quantity") > 0) & F.col("unit_price").isNotNull())
            .groupBy("source_file", "category")
            .agg(
                F.count("*").alias("transactions"),
                F.sum("quantity").alias("items_sold"),
                F.round(F.sum(F.col("quantity") * F.col("unit_price")), 2).alias("revenue"),
            )
            .orderBy("source_file", "category")
        )
        report.show(50, truncate=False)

        import csv
        report_file = PROJECT_ROOT / "data" / "processed" / "daily_report.csv"
        with open(report_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(report.columns)
            writer.writerows(report.collect())
        print(f"Report saved to {report_file}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()