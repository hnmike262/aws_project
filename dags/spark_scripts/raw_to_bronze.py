import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    current_timestamp, lit, col, input_file_name, to_date,
    explode, regexp_extract, split, trim, concat_ws, concat, size, expr,
    coalesce, when
)
from datetime import datetime

from pyspark.conf import SparkConf

# 1. Config Iceberg
conf = SparkConf()
conf.set("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
conf.set("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
conf.set("spark.sql.catalog.glue_catalog.warehouse", "s3://ecom-analyzer-lakehouse-hnmike/bronze/")
conf.set("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
conf.set("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
conf.set("spark.sql.defaultCatalog", "glue_catalog")

# 2. Init Spark with Config
sc = SparkContext.getOrCreate(conf=conf)
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)

print("\n=== Spark and Glue Context Initialized ===")
print(f"Spark Version: {spark.version}")
print(f"Python Version: {sys.version}")

# Global variables
BUCKET_NAME = "ecom-analyzer-lakehouse-hnmike"
RAW_PATH = f"s3://{BUCKET_NAME}/raw/raw_data/data.json"
BRONZE_DATABASE = "ecom_bronze"
BRONZE_LOCATION = f"s3://{BUCKET_NAME}/bronze/"

BRONZE_TABLES = {
    "raw_data": {"partitions": ["ingestion_date"]},
    "products": {"partitions": ["ingestion_date"]},
    "categories": {"partitions": ["ingestion_date"]}
}

print(f"\nBronze Layer Configuration:")
print(f"  Database: {BRONZE_DATABASE}")
print(f"  Location: {BRONZE_LOCATION}")
print(f"  Raw Path: {RAW_PATH}")
print(f"  Tables: {list(BRONZE_TABLES.keys())}")

## version 

def create_iceberg_table(df, table_name):
    #  set defaultCatalog,
    full_table_name = f"glue_catalog.{BRONZE_DATABASE}.{table_name}"
    print(f"\n---> Processing: {full_table_name}")
    
    try:
        # Drop cũ
        spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")
        
        # Ghi Iceberg V2
        df.writeTo(full_table_name) \
            .using("iceberg") \
            .tableProperty("format-version", "2") \
            .tableProperty("write.target-file-size-bytes", "134217728") \
            .partitionedBy("ingestion_date") \
            .create()
            
        print(f" Success: {table_name} created!")
    except Exception as e:
        print(f" Error: {str(e)}")

# Load Data
print(f"Reading: {RAW_PATH}")
raw_df = spark.read.option("multiline", "true").json(RAW_PATH)

# Add Metadata
raw_df = raw_df \
    .withColumn("ingestion_timestamp", current_timestamp()) \
    .withColumn("source_file", input_file_name()) \
    .withColumn("ingestion_date", to_date(current_timestamp())) \
    .withColumn("job_run_id", lit('run_' + datetime.now().strftime("%Y%m%d_%H%M%S")))

print(f"Records: {raw_df.count()}")

# 1. RAW_DATA
create_iceberg_table(raw_df, "raw_data")

# 2. PRODUCTS
products_df = raw_df.select(
    regexp_extract(col("url"), r'i\.(\d+)\.(\d+)', 1).alias("shop_id"),
    regexp_extract(col("url"), r'i\.(\d+)\.(\d+)', 2).alias("product_code"),
    col("title").alias("product_name"),
    col("price.current_price").alias("current_price"),
    col("ingestion_date")
).filter(col("product_code") != "")

create_iceberg_table(products_df, "products")

# 3. CATEGORIES
categories_df = raw_df.select(
    explode(col("category")).alias("cat"),
    col("ingestion_date")
).select(
    col("cat.category_id").alias("category_code"),
    col("cat.category_name"),
    col("ingestion_date")
).dropDuplicates(["category_code"])

create_iceberg_table(categories_df, "categories")

print("\n=== SUCCESS: ICEBERG TABLES CREATED ===")
job.commit()