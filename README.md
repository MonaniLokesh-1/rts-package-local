# rts-package-engine

An Apache Airflow-based pipeline that automates property tax and assessor data scraping for real-estate title orders, generates PDF packages, and stores results in S3 and MySQL.

---

## Stack

| Component | Version |
|-----------|---------|
| Apache Airflow | 3.1.5 (CeleryExecutor) |
| Python | 3.12 |
| Selenium (remote) | seleniarm/standalone-chromium |
| Database | MySQL (external) + PostgreSQL (Airflow metadata) |
| Storage | AWS S3 |
| AI | AWS Bedrock (Claude Haiku) + OpenAI |

---

## Quick Start (Docker)

```bash
# 1. Clone the repo
git clone git@github-spark:rtsorg/rts-package-engine.git
cd rts-package-engine

# 2. Copy and fill in credentials
cp airflow_variables.json.example airflow_variables.json
cp airflow_connections.json.example airflow_connections.json   # if available

# 3. Build images
docker compose build

# 4. Start all services
docker compose up -d

# 5. Import Airflow variables and connections
docker cp airflow_variables.json rts-package-engine-airflow-scheduler-1:/tmp/airflow_variables.json
docker exec rts-package-engine-airflow-scheduler-1 airflow variables import /tmp/airflow_variables.json

docker cp airflow_connections.json rts-package-engine-airflow-scheduler-1:/tmp/airflow_connections.json
docker exec rts-package-engine-airflow-scheduler-1 airflow connections import /tmp/airflow_connections.json
```

Airflow UI → **http://localhost:8081** (user: `airflow` / password: `airflow`)

---

## Airflow Variables

Copy `airflow_variables.json.example` → `airflow_variables.json` and fill in real values.

| Variable | Description |
|----------|-------------|
| `BEDROCK_ACCESS_KEY` | AWS Access Key ID for Bedrock |
| `BEDROCK_SECRET_KEY` | AWS Secret Access Key for Bedrock |
| `OPEN_AI_SECRET_KEY` | OpenAI API key |
| `S3_BUCKET_NAME` | S3 bucket name (e.g. `rts3.0`) |
| `S3_BUCKET_PREFIX` | S3 key prefix (e.g. `qa` or `prod`) |
| `AWS_REGION` | AWS region (e.g. `us-west-2`) |
| `REMOTE_CHROMEDRIVER_URL` | Selenium Grid URL (e.g. `remote_chromedriver:4444/wd/hub`) |
| `PHOENIX_SERVER_URL` | Arize Phoenix tracing URL (leave empty to disable) |
| `PHOENIX_PROJECT_NAME` | Phoenix project name |
| `PHOENIX_API_KEY` | Phoenix API key (leave empty if self-hosted) |

---

## Airflow Connections

| Connection ID | Type | Purpose |
|---------------|------|---------|
| `DB_CONNECTION_ID` | MySQL | Application database (`pps_dev_db`) |
| `AWS_CONNECTION_ID` | AWS | S3 access |
| `SSH_EC2` | SSH | EC2 bastion (if needed) |

---

## DAG

### `az_maricopa_package_dag`

Triggered manually with `{"order_id": <int>}`.

**Flow:**
1. `load_order_data` — fetches order + address from MySQL
2. `extract_and_branch` — determines `NEW_ORDER` vs `ADDITIONAL_NAME` path
3. (branch) `get_assessor_site_instructions` — loads Selenium schema from S3
4. (branch) `process_assessor_instructions` — runs browser automation, stores screenshots + data in S3 + MySQL
5. (branch) `get_tax_site_instructions` — loads tax schema from S3
6. (branch) `process_tax_instructions` — runs tax automation, generates PDF package
7. `final_tax_package` — uploads final PDF to S3, updates `packages_packages` table
8. `load_*_data_to_db` — persists scraped JSON to MySQL

**S3 structure:**

```
s3://<bucket>/<prefix>/
  Screenshots/<order_id>/assessor/
  Screenshots/<order_id>/tax/
  Documents/<order_id>/assessor/
  Package-Scraper-Instructions/<state>/<county>/ASSESSOR_INSTRUCTIONS.json
  Package-Scraper-Instructions/<state>/<county>/TAX_INSTRUCTIONS_OPTIMIZED.json
```

---

## Project Structure

```
rts-package-engine/
├── dags/
│   ├── az_maricopa_package_dag.py   # Main DAG
│   ├── core/
│   │   ├── constants.py             # Config & lazy Variable getters
│   │   ├── db_operations.py         # MySQL helpers
│   │   ├── enums.py                 # SiteType, ScreenshotTypes, etc.
│   │   ├── schemas.py               # Pydantic models
│   │   ├── utils.py                 # S3 upload, path helpers
│   │   └── tax_bill_downloader.py   # Tax PDF downloader
│   └── templates/
│       └── semi_annual_tax_cert_template.html
├── Dockerfile
├── docker-compose.yaml
├── requirements.txt
├── airflow_variables.json.example   # Safe to commit (no real values)
└── README.md
```
