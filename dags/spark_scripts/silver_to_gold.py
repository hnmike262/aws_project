import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime, timedelta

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

# 2. Định nghĩa Database
SILVER_DB = "ecom_silver"
GOLD_DB = "ecom_gold"

print("\n=== STARTING SILVER TO GOLD ETL ===")

# Tạo Gold Database
spark.sql(f"CREATE DATABASE IF NOT EXISTS {GOLD_DB}")

def save_gold_table(df, table_name):
    full_table = f"glue_catalog.{GOLD_DB}.{table_name}"
    print(f"\n---> Building Gold Table: {table_name}")
    try:
        # Xóa bảng cũ để tạo mới 
        spark.sql(f"DROP TABLE IF EXISTS {GOLD_DB}.{table_name}")
        
        # Ghi Iceberg
        df.writeTo(full_table) \
            .using("iceberg") \
            .tableProperty("format-version", "2") \
            .createOrReplace()
        print(f" Success: {table_name} created with {df.count()} records.")
    except Exception as e:
        print(f" Error: {str(e)}")
        
print("Reading Silver Data...")
silver_products = spark.table(f"glue_catalog.{SILVER_DB}.products")

# Lấy category cuối cùng trong mảng làm category chính
silver_prep = silver_products.withColumn(
    "main_category", element_at(col("category"), -1)
).select(
    "*",
    col("main_category.category_id").alias("cat_id"),
    col("main_category.category_name").alias("cat_name")
)


# Create dim_date table
print("Creating dim_date...")

def create_rolling_date_dimension(start_date, end_date):
    """
    Create a comprehensive rolling date dimension with multiple date attributes
    for dimensional modeling
    """
    dates = []
    current_date = start_date
    
    while current_date <= end_date:
        # Calculate additional date attributes for dimensional analysis
        day_of_week = current_date.weekday() + 1  
        week_of_year = current_date.isocalendar()[1]
        is_weekend = day_of_week in [6, 7]  
        
        dates.append({
            'date': current_date.date(),
            'day': current_date.day,
            'month': current_date.month,
            'year': current_date.year,
            'quarter': (current_date.month - 1) // 3 + 1,
            'day_of_week': day_of_week,
            'week_of_year': week_of_year,
            'is_weekend': is_weekend,
            'month_name': current_date.strftime('%B'),
            'day_name': current_date.strftime('%A')
        })
        current_date += timedelta(days=1)
    
    return dates

current_year = datetime.now().year
start_date = datetime(current_year, 1, 1)  # Start of current year
end_date = datetime(current_year, 12, 31)  # End of current year

dates = create_rolling_date_dimension(start_date, end_date)

# Create DataFrame with enhanced date attributes
date_df = spark.createDataFrame(dates)

# Add surrogate key using YYYYMMDD format for easy sorting and lookup
date_df = date_df.withColumn("date_id", 
    (year(col("date")) * 10000 + month(col("date")) * 100 + dayofmonth(col("date"))).cast(IntegerType())
)

# Reorder columns for dimensional table structure
dim_date_df = date_df.select(
    "date_id", 
    "date",
    "day", 
    "month", 
    "year", 
    "quarter",
    "day_of_week",
    "week_of_year",
    "is_weekend",
    "month_name",
    "day_name"
)

dim_date_df.printSchema()


# B. DIM_PRODUCTS
print("2. Creating DIM_PRODUCTS...")
dim_products = silver_prep.select(
    monotonically_increasing_id().alias("product_key"), # Surrogate Key
    col("product_code"),
    col("product_name"),
    col("price").alias("current_price"),
    col("shop_id"),
    col("product_image")
).distinct()
save_gold_table(dim_products, "dim_products")

# C. DIM_LOCATIONS
print("3. Creating DIM_LOCATIONS...")
dim_locations = silver_prep.select("location_name") \
    .filter(col("location_name").isNotNull()) \
    .distinct() \
    .withColumn("location_key", monotonically_increasing_id())
save_gold_table(dim_locations, "dim_locations")

# D. DIM_CATEGORIES
print("4. Creating DIM_CATEGORIES...")
dim_categories = silver_prep.select(
    col("cat_id").alias("category_code"),
    col("cat_name").alias("category_name")
).filter(col("category_code").isNotNull()) \
 .distinct() \
 .withColumn("category_key", monotonically_increasing_id())
save_gold_table(dim_categories, "dim_categories")

# ==========================================
# 5. TẠO BẢNG FACT (FACT_SALES)
# ==========================================
print("5. Creating FACT_SALES...")

# Join dữ liệu Silver với các bảng DIM để lấy Key
fact_sales = silver_prep.alias("s") \
    .join(dim_products.alias("p"), col("s.product_code") == col("p.product_code"), "left") \
    .join(dim_locations.alias("l"), col("s.location_name") == col("l.location_name"), "left") \
    .join(dim_categories.alias("c"), col("s.cat_id") == col("c.category_code"), "left") \
    .select(
        col("p.product_key"),
        coalesce(col("l.location_key"), lit(-1)).alias("location_key"),
        coalesce(col("c.category_key"), lit(-1)).alias("category_key"),
        
        # Tạo date_id từ cột ingestion_date hoặc processed_date
        date_format(col("s.processed_date"), "yyyyMMdd").cast(IntegerType()).alias("date_id"),
        
        # Số liệu (Measures)
        col("s.units_sold").cast(LongType()),
        col("s.price"),
        (col("s.units_sold") * col("s.price")).cast(DecimalType(20, 2)).alias("total_revenue"),
        col("s.discount_rate")
    )

save_gold_table(fact_sales, "fact_sales")

print("\n=== GOLD LAYER COMPLETED SUCCESSFULLY! ===")
job.commit()