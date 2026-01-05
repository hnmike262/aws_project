# AWS Project
[Hướng dẫn setup AWS datalake](docs/Setup%20aws%20datalake.md)

## Quick Start
## Cấu Trúc Thư Mục

```
aws_project/
├── .env                    # AWS credentials
├── Dockerfile
├── requirements.txt
├── dags/
│   ├── dbt/ecom_lakehouse/ # dbt project
│   └── lakehouse_dag.py    # DAG file
└── tests/                  # Docs chi tiết
```
### 1. Yêu Cầu
- Docker Desktop (đang chạy)
- Astro CLI: `winget install -e --id Astronomer.Astro`

### 2. Setup Project

```powershell
cd c:\Users\nnamn\Downloads\aws_project

# Khởi tạo Astro
astro dev init

# Tạo file .env với AWS credentials
```

**.env** (tạo file này):
```env
AWS_ACCESS_KEY_ID=your_key
AWS_SECRET_ACCESS_KEY=your_secret
AWS_DEFAULT_REGION=ap-southeast-2
ATHENA_S3_STAGING_DIR=s3://your-bucket/dbt/
```

### 3. Tổ Chức Thư Mục

```
dbt --version
dbt init "your-project"
```

### 4. Cấu Hình Files

**Dockerfile** - thêm:
```dockerfile
RUN python -m venv dbt_venv && \
    source dbt_venv/bin/activate && \
    pip install --no-cache-dir dbt-athena-community==1.8.0 && \
    deactivate
```

**requirements.txt** - thêm:
```
astronomer-cosmos==1.7.0
apache-airflow-providers-amazon>=8.0.0
```

### 5. Chạy

```powershell
astro dev start
```

Truy cập: http://localhost:8080 (admin/admin)

---

## Lệnh Thường Dùng

| Lệnh | Mô tả |
|------|-------|
| `astro dev start` | Khởi động |
| `astro dev stop` | Dừng |
| `astro dev restart` | Restart (sau khi sửa Dockerfile) |
| `astro dev bash` | Vào container debug |

## Debug dbt

```bash
astro dev bash
source /usr/local/airflow/dbt_venv/bin/activate
cd /usr/local/airflow/dags/dbt/ecom_lakehouse
dbt debug
dbt run
```

---

