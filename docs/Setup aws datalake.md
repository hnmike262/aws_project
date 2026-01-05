4.1 Tạo KMS Keys để mã hóa dữ liệu
Mục tiêu:
•	1 key cho dữ liệu S3
•	1 key cho Glue/ETL
(1) Khóa KMS cho S3 (ecom-lakehouse-s3-key)
•	Vào AWS KMS → Create key
•	Chọn:
o	Key type: Symmetric
o	Key usage: Encrypt and decrypt
•	Đặt:
o	Alias: ecom-lakehouse-s3-key
o	Description: khóa mã hóa dữ liệu S3 cho lakehouse
•	Quyền admin & usage: giữ mặc định (root)
•	Review → Finish
(2) Khóa KMS cho Glue (ecom-lakehouse-glue-key)
•	Lặp lại các bước trên, chỉ thay:
o	Alias: ecom-lakehouse-glue-key
o	Description: khóa KMS cho việc mã hóa job Glue/ETL.
 
________________________________________
4.2 Tạo các IAM Role cần thiết
 
Có 4 role chính:
(1) Glue Service Role – EcomLakehouseGlueRole
•	Vào IAM → Roles → Create role
•	Trusted entity:
o	AWS service → Glue
•	Attach policy:
o	AWSGlueServiceRole
o	AmazonS3FullAccess
o	AWSLakeFormationDataAdmin
•	Đặt:
o	Role name: EcomLakehouseGlueRole
o	Description: role cho Glue ETL jobs
•	Create role.
(2) Lake Formation Admin Role – EcomLakehouseLakeFormationRole
•	Create role
•	Trusted entity:
o	AWS service → Lake Formation
•	Attach policy:
o	AWSLakeFormationDataAdmin
o	AmazonS3FullAccess
o	IAMReadOnlyAccess
•	Đặt:
o	Role name: EcomLakehouseLakeFormationRole
o	Description: role admin cho governance Lake Formation.
(3) Athena Query Role – EcomLakehouseAthenaRole
•	Create role
•	Trusted entity:
o	Custom trust policy, dán JSON:
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Service": "athena.amazonaws.com"
      },
      "Action": "sts:AssumeRole"
    }
  ]
}
•	Attach policy:
o	AmazonAthenaFullAccess
o	AmazonS3ReadOnlyAccess
o	AWSGlueConsoleFullAccess
•	Đặt:
o	Role name: EcomLakehouseAthenaRole
o	Description: role cho Athena chạy query.
(4) Redshift Role – EcomLakehouseRedshiftRole
•	Create role
•	Trusted entity:
o	AWS service → Redshift – Customizable
•	Attach policy:
o	AmazonRedshiftAllCommandsFullAccess
o	AmazonS3ReadOnlyAccess
o	AWSGlueConsoleFullAccess
•	Đặt:
o	Role name: EcomLakehouseRedshiftRole
o	Description: role cho Redshift cluster.
(5) IAM User – hnmike
• Create IAM User
• Access type:
o Programmatic access (Access Key ID / Secret Access Key)
•	Attach policy:
•	AdministratorAccess 
AmazonAthenaFullAccess
AmazonS3FullAccess
AWSGlueConsoleFullAccess
AWSGlueServiceRole 

•	Đặt:
o	username:hnmike
o	Description: user ket noi dbt athena airflow.

________________________________________

________________________________________
4.3 Tạo SSM Parameter cho cấu hình chung
 Vào: AWS Systems Manager → Parameter Store → Create parameter
Tạo lần lượt:
1.	S3 bucket name
o	Name: /ecom-lakehouse/config/s3-bucket-name
o	Type: String
o	Value: ecom-analyzer-lakehouse
o	Description: bucket chính lưu dữ liệu Lakehouse.
2.	Glue role ARN
o	Name: /ecom-lakehouse/config/glue-role-arn
o	Type: String
o	Value: arn:aws:iam::YOUR-ACCOUNT-ID:role/EcomLakehouseGlueRole
o	Description: ARN của Glue role.
3.	KMS key ID cho S3
o	Name: /ecom-lakehouse/config/kms-s3-key-id
o	Type: String
o	Value: alias/ecom-lakehouse-s3-key
o	Description: key dùng mã hóa S3.
4.	Tên database trong Glue
o	Name: /ecom-lakehouse/config/database-name
o	Type: String
o	Value: ecom_lakehouse_db
o	Description: tên Glue catalog database.
________________________________________
5. Network VPC & Security Groups)
5.1 Tạo VPC cho Redshift & tài nguyên bảo mật
•	Vào VPC → Create VPC
•	Cấu hình:
o	Resources to create: VPC and more
o	Name tag: ecom-lakehouse-vpc
o	IPv4 CIDR: 10.0.0.0/16
o	IPv6: None
o	Tenancy: Default
o	AZs: 2
o	Public subnets: 2
o	Private subnets: 2
o	NAT gateway: In 1 AZ
o	VPC endpoints: None
o	Bật cả DNS hostnames & DNS resolution
•	Create VPC.
5.2 Tạo Security Groups
(1) Security Group cho Redshift – ecom-lakehouse-redshift-sg
•	Vào Security Groups → Create security group
•	Basic:
o	Name: ecom-lakehouse-redshift-sg
o	Description: cho Redshift cluster
o	VPC: ecom-lakehouse-vpc
•	Inbound:
o	Type: Redshift
o	Protocol: TCP
o	Port: 5439
o	Source: 10.0.0.0/16 (CIDR của VPC)
•	Outbound: giữ mặc định (All traffic)
•	Create.
(2) Security Group cho Glue – ecom-lakehouse-glue-sg
Bước 1 – tạo SG rỗng
•	Create security group:
o	Name: ecom-lakehouse-glue-sg
o	Description: cho kết nối Glue
o	VPC: ecom-lakehouse-vpc
•	Inbound: để trống
•	Outbound: giữ mặc định
•	Create.
Bước 2 – thêm self-reference
•	Chọn SG vừa tạo → Edit inbound rules
•	Add rule:
o	Type: All traffic
o	Protocol: All
o	Port: All
o	Source: Custom → chọn chính ecom-lakehouse-glue-sg (sg-xxxx).
→ Rule này cho phép các resource cùng SG nói chuyện với nhau (Glue job, connection, v.v.).

 
________________________________________
6. Phần C – Cấu hình S3 
Giả sử đã có bucket: ecom-analyzer-lakehouse với các folder: raw/, bronze/, silver/, gold/.
 
6.4 Tạo thêm các bucket khác
(1) Logs bucket – ecom-analyzer-lakehouse-logs
•	Create bucket:
o	Name: ecom-analyzer-lakehouse-logs
o	Region: cùng region
o	Object Ownership: ACLs disabled
o	Block Public Access: bật full
o	Versioning: Enable
o	Default encryption: SSE-KMS (ecom-lakehouse-s3-key)
•	Create.
•	Glue ETL đọc – xử lý – ghi output vào bucket này.
•	Athena đọc Iceberg tables từ bucket này.

 
(1) airflow-mwaa-hnmike
•	Là bucket chứa:
o	DAGs của Airflow
o	requirements.txt
o	plugins
o	scripts .py
•	Khi  deploy MWAA (Managed Airflow), AWS bắt bạn chọn một S3 bucket cố định để Airflow đọc DAG.
 
(2) aws-glue-assets-<accountid>-ap-southeast-2
Dùng để chứa:
•	Script Glue Jobs (Spark script)
•	Notebook checkpoints
•	Temporary output của Glue
•	Logs, artifacts khi chạy Glue job




________________________________________
7. Phần D – Lake Formation & Glue Data Catalog
7.1 Cấu hình Lake Formation cơ bản
•	Vào AWS Lake Formation
•	Data lake administrators → Add:
o	Thêm EcomLakehouseLakeFormationRole
•	Data lake locations → Register location:
o	Path: s3://ecom-analyzer-lakehouse/
o	IAM role: EcomLakehouseLakeFormationRole
7.2 Tạo Glue Database tích hợp với Lake Formation
•	Vào AWS Glue → Databases → Create database
•	Đặt:
o	Name: ecom_lakehouse_db
o	Location: s3://ecom-analyzer-lakehouse/
7.3 Gán quyền (grant) tập trung qua Lake Formation
•	Vào Lake Formation → Permissions → Data permissions → Grant
•	Cho Glue Role:
o	Principal: EcomLakehouseGlueRole
o	Database: ecom_lakehouse_db
o	Permissions: All
•	Cho Athena Role:
o	Principal: EcomLakehouseAthenaRole
o	Database: ecom_lakehouse_db
o	Permissions: All
 
3.2 Đăng ký thêm S3 locations cho các layer (bronze, silver, gold)
Ở Phần 1, ta đã đăng ký location chung. Phần này cần tách riêng cho từng layer.
(1) Cấp quyền admin cho EcomLakehouseGlueRole trong Lake Formation
•	Vào Lake Formation → Administrative roles and tasks → Data lake administrators → Add.
•	Chọn EcomLakehouseGlueRole → Confirm.
(2) Đăng ký location S3 cho từng layer
•	Vào Data lake locations → Register location.
•	Đăng ký lần lượt:
Bronze
•	Amazon S3 path: s3://ecom-analyzer-lakehouse/bronze/
•	IAM role: EcomLakehouseLakeFormationRole
•	Description: Bronze layer data location for ecom lakehouse
Silver
•	path: s3://ecom-analyzer-lakehouse/silver/
•	role: EcomLakehouseLakeFormationRole
Gold
•	path: s3://ecom-analyzer-lakehouse/gold/
•	role: EcomLakehouseLakeFormationRole
→ Sau đó, trên màn hình Data lake locations sẽ thấy 3 location tương ứng 3 layer.
4.1 Notebook raw_to_bronze – đọc JSON & tạo bảng Bronze
4.1.1 Tạo notebook trong Glue Studio
•	Vào AWS Glue → ETL jobs → Create job → Notebook.
•	Chọn Start fresh, role: EcomLakehouseGlueRole.
•	Đặt tên notebook: raw_to_bronze.
•	Chờ notebook khởi động (mặc định 5 workers). Có thể chỉnh bằng magic commands:
o	%glue_version 5.0
o	%worker_type G.1X
o	%number_of_workers 5
o	%idle_timeout 2880 (phút – nhớ stop khi không dùng để tiết kiệm chi phí).
4.1.2 Cấu hình Spark & Iceberg
Trong cell đầu tiên:
•	Cấu hình --datalake-formats=iceberg.
•	Thêm spark.sql.extensions & spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog.
•	Đặt warehouse trỏ về s3://ecom-analyzer-lakehouse/.
 Mục tiêu: mọi thao tác write table sẽ tạo bảng Iceberg trong Glue Catalog + S3.
4.1.3 Khởi tạo biến & tạo database Bronze
•	Biến chung:
o	BUCKET_NAME = "ecom-analyzer-lakehouse"
o	RAW_PATH = "s3://ecom-analyzer-lakehouse/raw/"
o	BRONZE_DATABASE = "ecom_bronze"
o	BRONZE_LOCATION = "s3://ecom-analyzer-lakehouse/bronze/"
•	Danh sách các bảng Bronze:
o	raw_data (partition theo ingestion_date)
o	products (partition ingestion_date)
o	categories (partition ingestion_date)
•	Tạo database:
CREATE DATABASE IF NOT EXISTS ecom_bronze
LOCATION 's3://ecom-analyzer-lakehouse/bronze/';
USE ecom_bronze;
4.1.4 Đọc JSON từ Raw & thêm metadata
•	Đọc:
raw_df = spark.read \
    .option("multiline", "true") \
    .json("s3://ecom-analyzer-lakehouse/raw/products-2024-06-26*.json")
•	Thêm cột metadata:
o	ingestion_timestamp – thời điểm load.
o	source_file – tên file nguồn.
o	ingestion_date – ngày ingest.
o	job_run_id – id run job.
4.1.5 Tạo bảng Iceberg từ Raw – bảng raw_data
Dùng hàm create_iceberg_table_v1:
•	Ghi DataFrame raw_df thành bảng Iceberg:
glue_catalog.ecom_bronze.raw_data, partition theo ingestion_date.
→ Đây là bảng raw_data giữ nguyên cấu trúc JSON nhưng có metadata.
4.1.6 Tách bảng products từ raw_data
•	Từ raw_df, chọn:
o	shop_id, product_code: dùng regexp_extract trên url (i.{shop}.{product}).
o	product_url, product_image, product_name, promotions.
o	current_price, original_price, discount_rate (để string – sẽ xử lý ở Silver).
o	sold, location.
o	category (giữ nguyên mảng).
o	Các cột metadata.
•	Lọc bỏ record thiếu product_code hoặc product_name.
•	Tạo bảng Iceberg ecom_bronze.products bằng API Iceberg mới (create_iceberg_table_v2):
o	format-version = 2 (hỗ trợ UPDATE/DELETE/MERGE).
o	write.target-file-size-bytes = 128MB.
o	Dọn dẹp metadata cũ.
4.1.7 Tách bảng categories
•	Dùng explode(category) để tách từng category_data.
•	Chọn:
o	category_code (category_id)
o	category_name
o	parent_code (parent_id)
o	metadata.
•	Lọc bỏ category không hợp lệ, dropDuplicates theo category_code.
•	Tạo bảng Iceberg ecom_bronze.categories.
 Kết quả Bronze:
•	raw_data: dữ liệu JSON đầy đủ.
•	products: bảng sản phẩm tách riêng, còn hơi “bẩn”.
•	categories: bảng danh mục tách riêng.
________________________________________
4.2 Notebook bronze_to_silver – làm sạch & chuẩn hóa dữ liệu
Logic phần đầu khá giống raw_to_bronze (config Iceberg, init Spark…), nhưng trọng tâm:
4.2.1 Định nghĩa các UDF làm sạch dữ liệu
1.	extract_sold_number(s)
o	Input: chuỗi sold (ví dụ "1.5k", "100", "2k+", …).
o	Xử lý:
	Nếu có k → nhân lên 1.000 (hoặc 100 trong một số case đặc biệt).
	Loại bỏ dấu ., ,.
	Trả về số nguyên (int).
2.	clean_location(location_str)
o	Xóa ký tự đặc biệt như "|", "TP.", " - ".
o	Trim khoảng trắng.
o	Chuyển lên chữ in hoa để chuẩn hóa (ví dụ: "Hưng Yên" → "HƯNG YÊN").
3.	clean_price(price_str)
o	Bỏ ký hiệu tiền tệ (₫), dấu chấm ngăn cách nghìn.
o	Thay dấu , thành . nếu cần.
o	Convert thành float (hoặc decimal sau này).
4.	clean_discount_rate(rate_str)
o	Bỏ %, dấu -.
o	Convert "30" → 0.30 dạng decimal.
Các UDF này được đăng ký thành udf() để dùng trong Spark SQL/df.
4.2.2 Tạo bảng products ở Silver
•	Đọc bronze_products_df từ glue_catalog.ecom_bronze.products.
•	Thêm processed_timestamp, processed_date, job_run_id.
•	Chọn & xử lý:
o	product_code, product_name (trim).
o	price, original_price, discount_rate → dùng UDF → cast DecimalType.
o	units_sold → extract_sold_number_udf(sold).
o	location_name → clean_location_udf(location).
o	Giữ category (mảng) để dùng sau.
o	Metadata xử lý.
•	Lọc record không có product_code hoặc product_name.
•	dropDuplicates("product_code").
•	Tạo bảng Iceberg SILVER_DATABASE.products (ví dụ ecom_silver.products).
 Kết quả Silver:
•	Giá trị đã sạch & chuẩn kiểu:
o	Giá: số thập phân.
o	Units_sold: số nguyên.
o	Địa điểm: chuẩn hóa.
•	Sẵn sàng để join và tạo dim / fact ở Gold.
________________________________________
4.3 Notebook silver_to_gold – tạo dimension & fact
4.3.1 Tạo dim_date
•	Viết hàm create_rolling_date_dimension(start_date, end_date):
o	Input: từ đầu năm đến cuối năm hiện tại (YYYY-01-01 → YYYY-12-31).
o	Với mỗi ngày, tính:
	day, month, year, quarter
	day_of_week (1–7)
	week_of_year
	is_weekend (T7, CN)
	month_name, day_name (Jan/Feb, Monday/Tuesday…).
•	Tạo DataFrame date_df.
•	Tạo date_id theo format YYYYMMDD (int).
•	Reorder cột thành dim_date_df rồi ghi thành bảng dimension dim_date (Iceberg) trong Gold.
4.3.2 Tạo fact_sales
•	Đọc silver_products_df từ glue_catalog.{SILVER_DATABASE}.products.
•	Tạo date_id hiện tại (VD: ngày chạy job) dạng YYYYMMDD.
•	Chuẩn bị tên bảng dim:
o	dim_products
o	dim_locations
o	dim_categories
o	dim_date
•	Tạo fact_prep_df:
o	Lấy:
	product_code
	units_sold
	price
	location_name
	category_code = lấy phần tử cuối trong category.category_id (leaf category).
•	Join từng bước:
1.	Join với dim_products (on product_code)
→ lấy product_id (surrogate key), units_sold, price,…
2.	Join với dim_locations (on location_name)
→ lấy location_id, nếu không có thì fill -1.
3.	Join với dim_categories (on category_code)
→ lấy category_id, nếu không có fill -1.
•	Tạo fact_sales_df:
o	sale_id: monotonically_increasing_id() (cast int).
o	date_id: dùng date_id đã tính.
o	category_id, product_id, location_id.
o	units_sold.
o	total_sales_amount = units_sold * price (Decimal 30,2).
→ Ghi ra bảng fact_sales ở Gold (Iceberg).
________________________________________
5. Dùng Glue Workflow để tự động hóa toàn bộ flow
Thay vì chạy từng notebook thủ công, ta dùng Glue Workflow để:
raw_to_bronze → bronze_to_silver → silver_to_gold
5.1 Tạo Workflow mới
1.	Vào AWS Glue → Workflows (orchestration).
2.	Add workflow → đặt tên → Create.
5.2 Thêm trigger khởi đầu
1.	Chọn workflow vừa tạo.
2.	Tab Graph → Add trigger → Add new.
3.	Đặt tên Start, trigger type: On demand → Add.
5.3 Thêm các node notebook
1.	Thêm node raw_to_bronze:
o	Add node → chọn job raw_to_bronze.
2.	Tạo trigger to_silver:
o	Chọn node raw_to_bronze → Add trigger.
o	Tên: to_silver.
o	Trigger type: Event.
o	Logic: Start after ALL watched event (chạy khi job trước success).
3.	Lặp lại cho chuỗi:
o	bronze_to_silver (job) + trigger to_gold.
o	silver_to_gold (job cuối).
5.4 Chạy & giám sát
1.	Run workflow:
o	Trong màn workflow detail → Run workflow.
o	Xem trạng thái ở tab History.
2.	Xem chi tiết:
o	Chọn 1 run → View run details.
o	Thấy trạng thái từng node (Success/Failed, log…).
________________________________________
6. Dùng Athena để query ad-hoc & kiểm tra chất lượng data
Sau khi workflow chạy OK:
•	Các database & bảng (Bronze/Silver/Gold) sẽ xuất hiện trong default catalog (Glue).
•	Mở Amazon Athena → Query editor:
o	Chọn workgroup phù hợp (ví dụ ecom-lakehouse-workgroup).
o	Chọn database Gold.
•	Thử một số query:
o	Kiểm tra top sản phẩm bán chạy (fact_sales join dim_products).
o	Doanh số theo danh mục (fact_sales join dim_categories).
o	Doanh số theo địa điểm (dim_locations).
o	Phân tích theo thời gian (dim_date).
