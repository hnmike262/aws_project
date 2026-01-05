-- setup_spectrum.sql
-- Run this in your Redshift Serverless Query Editor v2

-- 1. Create the External Schema
-- This connects Redshift to your existing Glue Data Catalog database 'ecom_gold'
-- Replace 'arn:aws:iam::YOUR_ACCOUNT_ID:role/RedshiftServerlessS3Role' with your actual IAM Role ARN
CREATE EXTERNAL SCHEMA IF NOT EXISTS spectrum_gold
FROM DATA CATALOG
DATABASE 'ecom_gold'
IAM_ROLE 'arn:aws:iam::YOUR_ACCOUNT_ID:role/RedshiftServerlessS3Role'
REGION 'us-east-1'; -- Change to your region

-- 2. Verify Access
-- You can now query your Iceberg tables directly
SELECT * 
FROM spectrum_gold.fact_sales 
LIMIT 10;

-- 3. (Optional) Create a Materialized View for Performance
-- If you need faster query speeds for a specific dashboard, you can cache data in Redshift
CREATE MATERIALIZED VIEW mv_gold_sales_summary AS
SELECT 
    date_id, 
    product_id, 
    SUM(total_sales_amount) as total_sales
FROM spectrum_gold.fact_sales
GROUP BY date_id, product_id;
