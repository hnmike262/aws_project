import sys
import re
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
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

# 2. Config Variables
BRONZE_DB = "ecom_bronze"
SILVER_DB = "ecom_silver"
BUCKET_NAME = "ecom-analyzer-lakehouse-hnmike"

print(f"\n=== STARTING BRONZE TO SILVER ETL ===")

# 3. Create Silver Database
spark.sql(f"CREATE DATABASE IF NOT EXISTS {SILVER_DB}")


# data transformation (xu ly du lieu)
# Define UDFs for data transformation
def extract_sold_number(s: str) -> int:
    """Extract sold number from string, handling 'k' notation"""
    if not s:
        return 0
    s = str(s).strip()
    if not s:
        return 0
    
    # Extract numeric part
    match = re.search(r'(\d+[.,]?\d*)[kK]?', s)
    if not match:
        return 0
    
    num_str = match.group(1)
    # Handle 'k' notation
    if 'k' in s.lower():
        if '.' in num_str or ',' in num_str:
            # For values like "1.5k" or "1,5k"
            num_str = num_str.replace('.', '').replace(',', '')
            return int(num_str) * 100
        return int(num_str) * 1000
    
    # Regular number
    return int(num_str.replace('.', '').replace(',', ''))

def clean_location(location_str: str) -> str:
    """Clean and normalize location strings"""
    if not location_str:
        return None
    
    # Remove special characters and normalize
    cleaned = location_str.replace("|", "").replace("TP.", "").replace(" - ", " ")
    cleaned = cleaned.strip()
    
    # Convert to uppercase for consistency
    return cleaned.upper() if cleaned else None

def clean_price(price_str: str) -> float:
    """Clean price strings and convert to float"""
    if not price_str:
        return 0.0
    
    # Remove currency symbols and dots (thousand separators)
    cleaned = str(price_str).replace('₫', '').replace('.', '').replace(',', '.')
    
    try:
        return float(cleaned)
    except:
        return 0.0

def clean_discount_rate(rate_str: str) -> float:
    """Clean discount rate strings and convert to decimal"""
    if not rate_str:
        return 0.0
    
    # Remove percentage sign and minus
    cleaned = str(rate_str).replace('%', '').replace('-', '').strip()
    
    try:
        # Convert to decimal (e.g., 30% -> 0.30)
        return float(cleaned) / 100.0
    except:
        return 0.0

# Register UDFs
extract_sold_number_udf = udf(extract_sold_number, LongType())
clean_location_udf = udf(clean_location, StringType())
clean_price_udf = udf(clean_price, FloatType())
clean_discount_rate_udf = udf(clean_discount_rate, FloatType())



def create_iceberg_table(df, table_name):
    full_table_name = f"glue_catalog.{SILVER_DB}.{table_name}"
    print(f"\n---> Processing Silver Table: {table_name}")
    try:
        # Xóa bảng cũ (để chạy lại được nhiều lần)
        spark.sql(f"DROP TABLE IF EXISTS {SILVER_DB}.{table_name}")
        
        # Ghi Iceberg
        df.writeTo(full_table_name) \
            .using("iceberg") \
            .tableProperty("format-version", "2") \
            .tableProperty("write.target-file-size-bytes", "134217728") \
            .partitionedBy("processed_date") \
            .createOrReplace()
            
        print(f" Success: {table_name} created!")
    except Exception as e:
        print(f" Error creating {table_name}: {str(e)}")

# doc du lieu tu tang bronze
print("Reading Bronze Raw Data...")
try:
    # [FIX] Đọc từ raw_data để lấy đủ cột
    bronze_df = spark.table(f"glue_catalog.{BRONZE_DB}.raw_data")
except:
    print("⚠️ Không đọc được raw_data, thử đọc products...")
    bronze_df = spark.table(f"glue_catalog.{BRONZE_DB}.products")

# B. Transform & Clean
silver_products_df = bronze_df.select(
    # Trích xuất lại ID
    regexp_extract(col("url"), r'i\.(\d+)\.(\d+)', 1).alias("shop_id"),
    regexp_extract(col("url"), r'i\.(\d+)\.(\d+)', 2).alias("product_code"),
    
    trim(col("title")).alias("product_name"), 
    col("image").alias("product_image"),
    col("url").alias("product_url"),
    
    # Clean Data
    clean_price_udf(col("price.current_price")).alias("price"), 
    clean_price_udf(col("price.original_price")).alias("original_price"),
    clean_discount_rate_udf(col("price.discount_rate")).alias("discount_rate"),
    extract_sold_number_udf(col("sold")).alias("units_sold"),
    clean_location_udf(col("location")).alias("location_name"),
    
    # [QUAN TRỌNG] Giữ lại cột Category
    col("category"), 
    
    # Metadata
    current_timestamp().alias("processed_timestamp"),
    to_date(current_timestamp()).alias("processed_date"),
    lit('bronze_to_silver_' + datetime.now().strftime('%Y%m%d_%H%M%S')).alias("job_run_id")
).filter(
    col("product_code") != ""
).dropDuplicates(["product_code"])

print(f"Silver Records: {silver_products_df.count()}")
silver_products_df.printSchema()

# C. Lưu bảng Products
create_iceberg_table(silver_products_df, "products")

# D. Lưu bảng Categories
try:
    print("\nProcessing Categories Reference Table...")
    silver_cats = bronze_df.select(explode(col("category")).alias("cat")) \
        .select(
            col("cat.category_id").alias("category_code"),
            col("cat.category_name").alias("category_name"),
            to_date(current_timestamp()).alias("processed_date")
        ).dropDuplicates(["category_code"])
    create_iceberg_table(silver_cats, "categories")
except Exception as e:
    print(f"Skipping categories table: {e}")

print("\n=== JOB COMPLETED SUCCESSFULLY ===")
job.commit()