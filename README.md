<div align="center">

# 🚀 Real-Time IoT Data Pipeline & Analytics System

**DEPI — Data Engineering Track** | **Group:** `DKH5_AIS5_S2` | **Repository:** `NHA-5-290`  
**Architecture:** Hybrid Lambda Data Pipeline (Speed Layer + Batch/Medallion Layer)

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)
![Pytest](https://img.shields.io/badge/Pytest-8%20Passed-0A9EDC?style=for-the-badge&logo=pytest&logoColor=white)

<br>

<img src="docs/Real-Time-IoT-Data-Pipeline-Architecture-Infograph.png" alt="Real-Time IoT Data Pipeline Infographic" width="100%">

<sub>📄 Prefer high-resolution vector format? <a href="docs/iot_pipeline_infographic.pdf">Download the Architecture Infographic (PDF)</a></sub>

</div>

<br>

An end-to-end, **production-style** Industrial IoT Data Engineering pipeline. This system simulates real-time telemetry from 5 industrial zones, streams live events through **Apache Kafka** for instant **Telegram Bot** alerting, orchestrates daily idempotent **Batch ETL** workflows using **Apache Airflow**, persists clean star-schema data into **PostgreSQL**, and visualizes both real-time and historical metrics on an interactive **Streamlit** dashboard.

---

## 📋 Table of Contents

1. [System Architecture](#system-architecture)
2. [Data Model (Star Schema)](#data-model)
3. [Dashboard & System Preview](#dashboard-preview)
4. [Key Engineering Features](#key-engineering-features)
5. [Project Directory Structure](#project-directory-structure)
6. [Prerequisites & System Installation](#prerequisites)
7. [Step-by-Step Project Setup](#project-setup)
8. [How to Run the Pipeline (Execution Order)](#execution-order)
9. [Orchestration with Apache Airflow](#airflow-orchestration)
10. [Running Automated Unit Tests](#unit-tests)
11. [Troubleshooting Common Issues](#troubleshooting)
12. [Known Limitations](#known-limitations)
13. [Future Improvements](#future-improvements)
14. [Team & Role Distribution](#team-distribution)
15. [License](#license)

---

<a id="system-architecture"></a>

## 🏗️ System Architecture

The pipeline follows a **Hybrid Lambda Architecture** combined with **Medallion** principles:

- **Speed Layer:** `iot_simulator.py` → `Apache Kafka` → `alert_service.py` → `Telegram Bot` & `fact_iot_alerts`
- **Batch & Medallion Layer:** `Daily CSVs (Bronze)` → `batch_etl.py (Apache Airflow)` → `fact_sensor_readings (Silver)` & `agg_hourly_metrics (Gold)`
- **Serving Layer:** `PostgreSQL (iot_db)` → `Streamlit & Plotly Dashboard`

<details>
<summary><b>📐 Click to expand ASCII Architecture Diagram</b></summary>

```text
                       ┌────────────────────────────────────┐
                       │          iot_simulator.py          │
                       │ (5 Industrial Zones, Battery Drain)│
                       └─────────────────┬──────────────────┘
                                         │
                      ┌──────────────────┴──────────────────┐
                      │ Dual-Write Ingestion                │
                      ▼ (Speed Layer)                       ▼ (Batch Layer / Bronze)
           ┌─────────────────────┐               ┌────────────────────────┐
           │    Apache Kafka     │               │  Daily Partitioned CSV │
           │  (iot_sensor_data)  │               │ (raw_sensor_logs_*.csv)│
           └──────────┬──────────┘               └───────────┬────────────┘
                      │                                      │
                      ▼ Real-Time Consumer                   ▼ Scheduled / Triggered
           ┌─────────────────────┐               ┌────────────────────────┐
           │  alert_service.py   │               │     Apache Airflow     │
           │ (Cooldown + Offline)│               │     (batch_etl.py)     │
           └────┬───────────┬────┘               └───────────┬────────────┘
                │           │                                │
                ▼           ▼                                ▼
      ┌──────────────┐   ┌──────────────────────────────────────────────┐
      │ Telegram Bot │   │       PostgreSQL Star Schema (iot_db)        │
      │ Instant Push │   │ • dim_sensors          (Dimension)           │
      └──────────────┘   │ • fact_sensor_readings (Silver Layer)        │
                         │ • agg_hourly_metrics   (Gold Layer)          │
                         │ • fact_iot_alerts      (Speed Incident Log)  │
                         │ • rejected_readings    (Audit / Quarantine)  │
                         └───────────────────────┬──────────────────────┘
                                                 │
                                                 ▼
                                 ┌──────────────────────────────┐
                                 │     Streamlit Dashboard      │
                                 │ (Live Telemetry + DB History)│
                                 └──────────────────────────────┘
```

</details>

---

<a id="data-model"></a>

## 🗄️ Data Model (PostgreSQL Star Schema)

The warehouse (`iot_db`) is modeled as a Star Schema centered on `dim_sensors`, with `rejected_readings` intentionally isolated without Foreign Keys so corrupted payloads never break the Batch ETL pipeline.

<div align="center">
  <a href="docs/sql_schema.png"><img src="docs/sql_schema.png" alt="PostgreSQL Star Schema ER Diagram" width="90%"></a>
</div>

---

<a id="dashboard-preview"></a>

## 📸 Dashboard & System Preview

### Live Telemetry & Sensor Heartbeats (Speed Layer — Tab 1)

<a href="docs/dashboard1.png"><img src="docs/dashboard1.png" alt="Live KPIs and Sensor Heartbeats" width="100%"></a>

### Anomaly Distribution & Real-Time Incident Log (`fact_iot_alerts`)

<a href="docs/dashboard3.png"><img src="docs/dashboard3.png" alt="Outliers, Alerts Breakdown and Incident Log" width="100%"></a>

### Historical Warehouse Analytics (Batch Layer — Tab 2)

<a href="docs/historical_dashboard.png"><img src="docs/historical_dashboard.png" alt="Batch Layer Historical Analytics" width="100%"></a>

### Real-Time Telegram Bot Alerts (Breaches & Offline Heartbeat)

<a href="docs/telegram_alerts.png"><img src="docs/telegram_alerts.png" alt="Real-Time Telegram Bot Alerts" width="100%"></a>

---

<a id="key-engineering-features"></a>

## ✨ Key Engineering Features

1. **Zone-Specific Profiles (`dim_sensors`):** Each industrial sensor operates under realistic physical thresholds (e.g., `Cold_Storage_A` requires `-2°C` to `8°C`, while `Factory_Floor_1` tolerates up to `40°C`).
2. **Full Telemetry Utilization:** Captures temperature, humidity, stateful gradual battery drain (`battery_pct`), and sensor heartbeats (`timestamp_utc`) to detect both environmental breaches and offline devices.
3. **Safe Daily Partitioning:** The simulator writes to daily logs (`raw_sensor_logs_YYYY-MM-DD.csv`) with automatic header initialization, allowing the ETL to safely archive closed days.
4. **Idempotent & Upsert Batch ETL:**
   - Fact loads use `ON CONFLICT (reading_id) DO NOTHING` to prevent duplicate failures on re-runs.
   - Hourly aggregations use `ON CONFLICT (sensor_id, record_hour) DO UPDATE` (Upsert) to preserve primary/foreign key constraints.
5. **Automated Data Quality Auditing:** Physically impossible or corrupted rows are filtered out and logged into a dedicated, FK-free `rejected_readings` quarantine table with rejection reasons.
6. **Smart Alerting with Cooldown:** Prevents Telegram notification spam via a 60-second per-sensor cooldown window and alerts when any sensor goes offline for `>60` seconds or drops below `20%` battery.

---

<a id="project-directory-structure"></a>

## 📂 Project Directory Structure

```text
iot_pipeline/
├── .env                    # Environment variables (Tokens, DB URLs - Git ignored)
├── .gitignore              # Prevents committing secrets, cache, and raw CSV data
├── LICENSE                 # MIT License
├── README.md               # Complete setup and operational documentation
├── requirements.txt        # Python package dependencies
├── config.py               # Centralized configuration, sensor profiles & rule engine
├── schema.sql              # PostgreSQL DDL (Star Schema, Indexes, Audit tables)
├── iot_simulator.py        # Dual-write IoT data generator (Kafka + Daily CSV)
├── docs/
│   ├── Real-Time-IoT-Data-Pipeline-Architecture-Infograph.png  # Architecture infographic
│   ├── iot_pipeline_infographic.pdf                            # High-resolution vector infographic
│   ├── sql_schema.png                                          # PostgreSQL Star Schema ER diagram
│   ├── dashboard1.png                                          # Live telemetry & heartbeats screenshot
│   ├── dashboard3.png                                          # Outliers & incident log screenshot
│   ├── historical_dashboard.png                                # Historical batch analytics screenshot
│   └── telegram_alerts.png                                     # Real-time Telegram alerts screenshot
├── data/                   # Active daily CSV logs generated by the simulator (Bronze)
├── archive/                # Processed CSV logs archived by the Batch ETL (created automatically)
├── airflow/
│   └── iot_etl_dag.py      # Apache Airflow DAG for daily ETL orchestration
├── etl/
│   └── batch_etl.py        # Idempotent Batch ETL & Data Quality script
├── streaming/
│   └── alert_service.py    # Real-time Kafka consumer & Telegram alert service
├── dashboard/
│   └── app.py              # Interactive Streamlit dashboard (Live + Historical tabs)
└── tests/
    └── test_pipeline.py    # Pytest unit test suite (8 automated tests)
```

---

<a id="prerequisites"></a>

## 🛠️ Prerequisites & System Installation

Before setting up the Python project, ensure **Python 3.11+**, **Apache Kafka**, and **PostgreSQL** are installed and running on your machine.

### macOS (Homebrew)
```bash
# 1. Install Kafka and PostgreSQL
brew install kafka postgresql

# 2. Start both services in the background
brew services start kafka
brew services start postgresql
```

### Ubuntu / Debian Linux (or WSL2)
```bash
sudo apt update
sudo apt install -y python3-pip python3-venv postgresql postgresql-contrib default-jre
sudo service postgresql start
# Ensure Apache Kafka is downloaded and running on localhost:9092
```

---

<a id="project-setup"></a>

## ⚙️ Step-by-Step Project Setup

### Step 1: Clone the Repository
Place the project in a standard directory (avoid `Desktop` on macOS so Airflow background processes have read/write permissions):
```bash
mkdir -p ~/projects
cd ~/projects
git clone https://github.com/nhahub/NHA-5-290.git iot_pipeline
cd iot_pipeline
```

### Step 2: Create & Activate a Python Virtual Environment (Recommended)
```bash
python3 -m venv venv
source venv/bin/activate
```

### Step 3: Install Python Dependencies
```bash
python3 -m pip install --upgrade pip
python3 -m pip install -r requirements.txt
```

### Step 4: Create the PostgreSQL Database & Tables
```bash
# Create a fresh database (if re-initializing, drop old tables/DB first)
createdb iot_db

# Execute the schema script to create tables, indexes, and seed dim_sensors
psql -d iot_db -f schema.sql
```

### Step 5: Configure Environment Variables (`.env`)
Create a `.env` file in the root directory (`~/projects/iot_pipeline/.env`):
```bash
nano .env
```
Paste the following configuration and replace the Telegram placeholders with your actual credentials:
```ini
TELEGRAM_BOT_TOKEN=your_botfather_token_here
TELEGRAM_CHAT_ID=your_telegram_chat_id_here
DB_URL=postgresql+psycopg2://localhost:5432/iot_db
DB_DSN=dbname=iot_db host=localhost port=5432
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=iot_sensor_data
```

> **💡 How to get Telegram Credentials (Optional but Recommended):**
> 1. Message `@BotFather` on Telegram and send `/newbot` to get your `TELEGRAM_BOT_TOKEN`.
> 2. Open a chat with your newly created bot and click **Start**.
> 3. Message `@userinfobot` on Telegram to get your numeric `TELEGRAM_CHAT_ID`.

> **🔒 Security:** `.env` is listed in `.gitignore`. Never commit real tokens. If a token is ever exposed, revoke it with `/revoke` in `@BotFather` and generate a new one.

---

<a id="execution-order"></a>

## 🚀 How to Run the Pipeline (Execution Order)

To run the complete end-to-end system locally, open **4 Terminal windows** inside `~/projects/iot_pipeline` with your virtual environment activated (`source venv/bin/activate`):

### Terminal 1: Start the IoT Data Simulator
Generates sensor readings every 5 seconds, sends JSON events to Kafka, and appends rows to today's CSV file (`data/raw_sensor_logs_YYYY-MM-DD.csv`).
```bash
python3 iot_simulator.py
```

### Terminal 2: Start the Real-Time Alert Service
Listens to the Kafka topic in real time, checks readings against zone thresholds in `dim_sensors`, logs breaches into `fact_iot_alerts`, and sends instant Telegram notifications.
```bash
python3 streaming/alert_service.py
```

### Terminal 3: Run the Batch ETL Pipeline
Cleans today's CSV file, logs any corrupted records to `rejected_readings`, performs idempotent inserts into `fact_sensor_readings`, and upserts hourly metrics into `agg_hourly_metrics`.
```bash
python3 etl/batch_etl.py
```
*(You can also pass a specific date: `python3 etl/batch_etl.py --date 2026-11-04 --archive`)*

Verify data loaded into PostgreSQL:
```bash
psql -d iot_db -c "SELECT COUNT(*) FROM fact_sensor_readings;"
```

### Terminal 4: Launch the Live & Historical Dashboard
Opens the interactive Streamlit web application in your browser at `http://localhost:8501`.
```bash
streamlit run dashboard/app.py
```
- **Tab 1 (Live Speed Layer):** Auto-refreshes every 3 seconds without blocking the UI, showing live KPIs, per-sensor online/offline heartbeat status, battery drain progress bars, temperature spread & outliers, and the real-time `fact_iot_alerts` incident log.
- **Tab 2 (Batch Layer):** Displays historical hourly aggregations from `agg_hourly_metrics` (Hourly Average Temperature Heatmap by Zone & Hourly Anomalies Count per Zone), warehouse summaries, and the `rejected_readings` Data Quality audit table.

---

<a id="airflow-orchestration"></a>

## ⏱️ Orchestration with Apache Airflow

To automate the Batch ETL pipeline on a daily schedule using **Apache Airflow 3**:

1. **Set Airflow Home & Copy the DAG:**
   ```bash
   export AIRFLOW_HOME=~/airflow
   mkdir -p ~/airflow/dags
   cp airflow/iot_etl_dag.py ~/airflow/dags/
   ```
   *(Make sure `PROJECT_ROOT` inside `~/airflow/dags/iot_etl_dag.py` matches your local project path.)*

2. **Start Airflow Standalone Server** (from the same activated virtual environment, so the DAG's ETL task can import the project's dependencies):
   ```bash
   airflow standalone
   ```
   Airflow will initialize its metadata database, start the scheduler and API server, and print the `admin` password in the terminal.

3. **Trigger & Monitor the DAG:**
   - Open `http://localhost:8080` and log in with username `admin` and the generated password.
   - Locate **`iot_batch_etl_pipeline`**, unpause the toggle switch, and click **Play (▶) → Trigger DAG**.
   - Watch the 3 tasks (`check_daily_csv_exists` ➔ `run_etl_and_aggregations` ➔ `archive_processed_csv`) turn green.

---

<a id="unit-tests"></a>

## 🧪 Running Automated Unit Tests

The repository includes a `pytest` suite (`tests/test_pipeline.py`) that verifies the rule engine (`Normal`, `Warning`, `Critical`, and humidity anomalies), daily file path partitioning, sensor profile bounds, and Data Quality filtering.

```bash
python3 -m pytest -v
```
Expected output: **`8 passed`** in green.

---

<a id="troubleshooting"></a>

## 🔧 Troubleshooting Common Issues

| Issue | Resolution |
| :--- | :--- |
| **`KafkaUnavailableError` / Connection Refused on Port `9092`** | Ensure Kafka is running via `brew services start kafka` (macOS). If it crashes, restart with `brew services restart kafka`. |
| **`psycopg2.OperationalError` connecting to `localhost`** | Ensure PostgreSQL is running (`brew services start postgresql`), and confirm `createdb iot_db` and `psql -d iot_db -f schema.sql` were executed. |
| **`zsh: /opt/homebrew/bin/pytest: bad interpreter`** | Always invoke tools via `python3 -m pytest -v` or `python3 -m streamlit run dashboard/app.py` to use the active virtual environment. |
| **No Telegram Messages Received** | Confirm `.env` has no quotes around values, you clicked **Start** in the bot chat, and `TELEGRAM_CHAT_ID` is your numeric user ID from `@userinfobot`. |

---

<a id="known-limitations"></a>

## ⚠️ Known Limitations

- **Single-Node Local Deployment:** Runs locally with a single Kafka broker, PostgreSQL instance, and `airflow standalone` without Docker orchestration.
- **Dual-Write Ingestion:** `iot_simulator.py` writes directly to both Kafka and local CSV files; in a distributed production environment, a dedicated Kafka Sink Consumer should populate the Bronze layer to guarantee consistency.
- **Random Sensor Selection vs. 60s Offline Check:** Because the simulator picks a random sensor every 5 seconds, a sensor may occasionally not be selected for over 60 seconds, triggering a false-positive `SENSOR_OFFLINE` alert.

---

<a id="future-improvements"></a>

## 🔮 Future Improvements

- **Object Storage Bronze Layer:** Migrate local CSV storage to S3-compatible **MinIO** (or AWS S3) using a dedicated Kafka Sink Consumer to eliminate dual-write risks and decouple storage from compute.
- **Advanced Historical BI:** Connect **Power BI** (or expand Streamlit into a 3-tab industrial suite) for executive SLA reporting, anomaly heatmaps, and automated data quality scoring.
- **Containerization & Distributed Scale:** Package services with `docker-compose` for one-command deployment, and swap `Pandas` with **PySpark** if sensor volume scales to thousands of devices.

---

<a id="team-distribution"></a>

## 👥 Team & Role Distribution

<!-- TODO before submission: replace "Member 2" / "Member 3" with the real names and responsibilities. -->

| Member | Role | Key Responsibilities |
| :--- | :--- | :--- |
| **El-Sayed Abdallah** | Team Leader & Data Engineer | System Architecture, Kafka Streaming, Batch ETL, Airflow DAG & Integration |
| **Member 2** | Data Engineer | *Add responsibilities* |
| **Member 3** | Data Engineer | *Add responsibilities* |

---

<a id="license"></a>

## 📄 License

This project is licensed under the **MIT License**. See the [LICENSE](LICENSE) file for details.
