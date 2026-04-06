# 🛡️ Real-Time Fraud Detection using Big Data & Analytics Tools

> A production-grade, end-to-end real-time fraud detection system built with Apache Kafka, Apache Spark, XGBoost, Airflow, MLflow, MinIO, PostgreSQL, Redis, Prometheus, and Grafana — all containerised with Docker Compose.

---

## 📋 Table of Contents

- [Overview](#-overview)
- [Architecture](#-architecture)
- [Tech Stack](#-tech-stack)
- [Project Structure](#-project-structure)
- [ML Model](#-ml-model)
- [Services & Ports](#-services--ports)
- [Getting Started](#-getting-started)
- [Configuration](#-configuration)
- [API Endpoints](#-api-endpoints)
- [Fraud Detection Rules](#-fraud-detection-rules)
- [Monitoring](#-monitoring)
- [Scripts Reference](#-scripts-reference)
- [Model Performance](#-model-performance)

---

## 🔍 Overview

This system simulates and detects financial fraud in real time by streaming synthetic transactions through a Kafka cluster, scoring them using a trained XGBoost ensemble model via Spark Structured Streaming, and displaying results on a live web dashboard.

**Key capabilities:**
- 🚀 Real-time transaction ingestion at scale via a 3-broker Kafka cluster (SSL-secured)
- ⚡ Sub-second fraud scoring with Apache Spark Structured Streaming
- 🧠 Ensemble ML model (XGBoost + LightGBM + CatBoost) trained and versioned by Airflow + MLflow
- 🔐 End-to-end encryption of transaction payloads (Fernet)
- 🔁 Feedback loop — detected frauds are fed back into the training pipeline
- 📊 Live dashboard with SHAP explainability per transaction
- 🧱 Fully containerised with Docker Compose (one-command startup)

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        FRONTEND TIER                            │
│   Browser ──► Flask Web App (port 3000) ──► Redis Cache         │
└──────────────────────────┬──────────────────────────────────────┘
                           │
┌──────────────────────────▼──────────────────────────────────────┐
│                       BACKEND TIER                              │
│                                                                 │
│  ┌───────────────────────────────────────────────────────────┐  │
│  │  Data Ingestion Pipeline                                  │  │
│  │  Kafka Producer ──► [Fernet Encryption]                   │  │
│  │       │                                                   │  │
│  │       ▼                                                   │  │
│  │  Kafka Cluster (3 Brokers + Zookeeper) ─ SSL/TLS         │  │
│  │       │                                                   │  │
│  │       ▼                                                   │  │
│  │  Secure Gateway (decrypt + re-publish)                    │  │
│  └───────────────────────┬───────────────────────────────────┘  │
│                          │                                      │
│  ┌───────────────────────▼───────────────────────────────────┐  │
│  │  Spark Cluster (1 Master + 2 Workers + Inference Job)     │  │
│  │  Structured Streaming ─ Feature Engineering ─ ML Scoring  │  │
│  │       │                                                   │  │
│  │       ▼                                                   │  │
│  │  PostgreSQL (results) + RAM Volume (dashboard feed)       │  │
│  └───────────────────────┬───────────────────────────────────┘  │
│                          │                                      │
│  ┌───────────────────────▼───────────────────────────────────┐  │
│  │  ML Lifecycle (Airflow + MLflow + MinIO S3)               │  │
│  │  DAG: fetch → engineer → SMOTE → train → evaluate → save  │  │
│  └───────────────────────────────────────────────────────────┘  │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
                           │
┌──────────────────────────▼──────────────────────────────────────┐
│                     MONITORING TIER                             │
│   Prometheus (metrics) ──► Grafana (dashboards)                 │
│   Redis Exporter                                                │
└─────────────────────────────────────────────────────────────────┘
```

### Data Flow

```
Kafka Producer (synthetic/replay transactions)
         │
         ▼  [Fernet encrypted]
  Kafka Cluster (3 brokers, SSL)
         │
         ▼
  Secure Gateway (decrypt → re-route)
         │
         ▼
  Spark Streaming (10s micro-batches)
     ├── Feature Engineering (velocity, z-score, time encoding)
     ├── RobustScaler (loaded from MinIO)
     └── XGBoost Ensemble Scoring
         │
         ▼
  PostgreSQL + RAM Volume ──► Web Dashboard
         │
         ▼  [Feedback Loop]
  detected_frauds.csv ──► Airflow Retraining DAG
```

---

## 🛠️ Tech Stack

| Layer | Technology |
|-------|-----------|
| **Stream Ingestion** | Apache Kafka 3-broker cluster (Confluent 7.3.0) + Zookeeper |
| **Stream Processing** | Apache Spark Structured Streaming (PySpark) |
| **ML Training** | XGBoost, LightGBM, CatBoost, SMOTE, Optuna (hyperparameter tuning) |
| **ML Lifecycle** | Apache Airflow (DAG orchestration) + MLflow (experiment tracking) |
| **Model Storage** | MinIO (S3-compatible object storage) |
| **Explainability** | SHAP (TreeExplainer) |
| **Web App** | Flask + Pandas (REST API + live dashboard) |
| **Caching** | Redis (LRU, 4 GB RAM cache) |
| **Database** | PostgreSQL 13 |
| **Security** | Fernet symmetric encryption + Kafka SSL/TLS (JKS keystores) |
| **Monitoring** | Prometheus + Grafana + Redis Exporter |
| **Containerisation** | Docker + Docker Compose |
| **Data Generation** | Faker (synthetic transactions with fraud patterns) |

---

## 📁 Project Structure

```
.
├── docker-compose.yml           # Full stack orchestration (18 services)
├── config.yaml                  # ML config (features, model params, streaming)
├── model.json                   # Pre-trained XGBoost model weights
├── scaler.pkl                   # Pre-fitted RobustScaler
├── FEEDBACK_LOOP.md             # Feedback loop architecture doc
├── MODEL_EXPLAINED.md           # ML model explanation (plain English)
├── mongodb_connection_guide.md  # MongoDB integration guide
├── manual_fraud_check_sample.csv# Sample CSV for manual upload fraud check
│
├── src/
│   ├── producer/                # Kafka transaction producer
│   │   ├── main.py              # Generator + Replay mode producer
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   │
│   ├── spark/                   # Spark streaming inference
│   │   ├── streaming_job.py     # Main PySpark streaming job
│   │   ├── submit.sh            # Spark submit script
│   │   ├── debug.py             # Debugging utilities
│   │   ├── build.sbt            # Scala build (optional Scala job)
│   │   ├── src/main/scala/      # Scala streaming implementation
│   │   ├── requirements.txt
│   │   ├── Dockerfile
│   │   └── Dockerfile.cluster
│   │
│   ├── gateway/                 # Secure payload decryption gateway
│   │   ├── secure_gateway.py
│   │   ├── requirements.txt
│   │   └── Dockerfile
│   │
│   ├── airflow/                 # ML training pipeline
│   │   ├── dags/
│   │   │   ├── fraud_detection_training_enhanced.py  # Main training DAG
│   │   │   └── historical_data.csv                   # Seed training data
│   │   └── Dockerfile
│   │
│   ├── web_app/                 # Flask dashboard
│   │   ├── app.py               # REST API + SHAP explainability
│   │   ├── redis_cache.py       # Redis caching layer
│   │   ├── templates/index.html # Live dashboard UI
│   │   └── Dockerfile
│   │
│   └── monitoring/              # Observability stack
│       ├── prometheus.yml
│       └── grafana/
│           ├── dashboards/redis.json
│           └── provisioning/
│
├── scripts/                     # Setup & verification scripts
│   ├── generate_mock_data.py    # Generate synthetic transaction CSV
│   ├── train_and_upload.py      # Standalone training + MinIO upload
│   ├── validate_model.py        # Model validation script
│   ├── create_buckets.py        # MinIO bucket initialisation
│   ├── init_services.py         # Service health check & init
│   ├── sync_feedback.py         # Feedback loop sync
│   ├── generate_kafka_ssl.sh    # Kafka SSL certificate generation
│   ├── verify_system.sh/.ps1    # Full system health check
│   ├── verify_phase2.py         # Phase 2 verification
│   ├── verify_phase3_*.py       # Phase 3 verification (RAM processing)
│   ├── verify_phase10.py        # Phase 10 (shadow/canary) verification
│   └── wait-for-it.sh           # Service dependency readiness check
│
└── tests/                       # Test suite
    ├── conftest.py
    ├── test_feature_engineering.py
    └── test_rules.py
```

---

## 🧠 ML Model

### Training Pipeline (Airflow DAG: `fraud_detection_training_enhanced`)

```
Step 1: fetch_data       → Generate 100,000 synthetic transactions (5% fraud)
Step 2: engineer_features → Temporal + Velocity + Statistical features
Step 3: preprocess        → RobustScaler + SMOTE oversampling (50/50 balance)
Step 4: train_models      → XGBoost + LightGBM + CatBoost (parallel)
Step 5: ensemble          → Weighted average (40% XGB + 35% LGB + 25% CBC)
Step 6: optimise_threshold → F2-score sweep → best threshold saved to MinIO
```

### Fraud Patterns Detected

| Pattern | Signal |
|---------|--------|
| **Structuring** | Transactions just below $10,000 to avoid reporting |
| **Card Testing** | Many micro-transactions (< $5) in quick succession |
| **Account Takeover** | Sudden high-value transaction after normal history |
| **High-Risk Hours** | Large or frequent txns between 11 PM – 5 AM |
| **High-Value** | Any single transaction exceeding $4,500 |

### Feature Set

| Category | Features |
|----------|----------|
| **Temporal** | `hour_sin`, `hour_cos`, `day_of_week`, `is_weekend` |
| **Velocity** | `tx_count_1h`, `tx_count_24h`, `amount_last_1h` |
| **Statistical** | `user_amount_mean`, `user_amount_std`, `amount_z_score`, `avg_diff_ratio` |
| **Risk** | `terminal_fraud_rate`, `amount_x_tx_count` |
| **PCA** | `V1` – `V28` (noise-reduced statistical components) |

### Model Performance

| Metric | Value |
|--------|-------|
| **Accuracy** | 97.1% |
| **Recall** | 72.7% |
| **Precision** | ~72% |
| **F1 Score** | 84.2% |
| **F2 Score** | 76.9% |
| **ROC-AUC** | 94.5% |
| **PR-AUC** | 90.5% |
| **Optimal Threshold** | 0.15 |

---

## 🌐 Services & Ports

| Service | Port | URL |
|---------|------|-----|
| **Web Dashboard** | 3000 | http://localhost:3000 |
| **Airflow UI** | 8081 | http://localhost:8081 |
| **MLflow UI** | 5000 | http://localhost:5000 |
| **MinIO Console** | 9001 | http://localhost:9001 |
| **MinIO API** | 9000 | http://localhost:9000 |
| **Spark Master UI** | 8085 | http://localhost:8085 |
| **Spark Worker 1** | 8083 | http://localhost:8083 |
| **Spark Worker 2** | 8084 | http://localhost:8084 |
| **Prometheus** | 9090 | http://localhost:9090 |
| **Grafana** | 3001 | http://localhost:3001 |
| **PostgreSQL** | 5432 | `postgres://localhost:5432` |
| **Redis (Cache)** | 6379 | `redis://localhost:6379` |
| **Redis (RAM)** | 6380 | `redis://localhost:6380` |
| **Kafka Broker 1 (SSL)** | 9094 | `kafka://localhost:9094` |
| **Kafka Broker 2 (SSL)** | 9095 | `kafka://localhost:9095` |
| **Kafka Broker 3 (SSL)** | 9096 | `kafka://localhost:9096` |
| **Zookeeper** | 2181 | `zookeeper://localhost:2181` |

---

## 🚀 Getting Started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (v20+)
- [Docker Compose](https://docs.docker.com/compose/) (v2+)
- At least **12 GB RAM** allocated to Docker
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/arunkumar1701/Real-time-fraud-detection-using-bda-tools.git
cd Real-time-fraud-detection-using-bda-tools
```

### 2. Configure Environment Variables

Create a `.env` file in the project root (see `.env.example` for reference):

```env
# PostgreSQL
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
POSTGRES_DB=fraud_detection

# Airflow
AIRFLOW_UID=50000
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow

# MLflow
MLFLOW_DB_URL=postgresql+psycopg2://postgres:postgres@postgres/mlflow

# MinIO
MINIO_ROOT_USER=minio
MINIO_ROOT_PASSWORD=minio123

# Kafka Encryption
ENCRYPTION_KEY=<your-fernet-key>  # Generate: python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 3. Generate Kafka SSL Certificates

```bash
# Linux / macOS
bash scripts/generate_kafka_ssl.sh

# Windows (PowerShell)
.\scripts\generate_kafka_ssl.ps1
```

### 4. Start the Full Stack

```bash
docker-compose up -d
```

> ⏳ First startup takes 3–5 minutes for all services to become healthy.

### 5. Initialise Services

```bash
# Create MinIO buckets
python scripts/create_buckets.py

# Upload pre-trained model to MinIO
python scripts/train_and_upload.py

# Verify all services are healthy
python scripts/init_services.py
```

### 6. Access the Dashboard

Open your browser and go to:  
**http://localhost:3000**

---

## ⚙️ Configuration

All ML and streaming parameters are in `config.yaml`:

```yaml
data:
  num_samples: 100000     # Training dataset size
  fraud_ratio: 0.05       # 5% fraud in synthetic data

streaming:
  batch_interval: "10 seconds"
  watermark: "10 minutes"
  window_duration: "1 hour"

model_params:
  xgboost:
    n_estimators: 200
    max_depth: 6
    learning_rate: 0.05
    scale_pos_weight: 19  # Class weight for 5% fraud

training:
  use_smote: true
  hyperparameter_tuning: true
  n_tuning_trials: 20     # Optuna trials
```

---

## 📡 API Endpoints

All endpoints are served by the Flask web app at `http://localhost:3000`.

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/` | Live dashboard UI |
| `GET` | `/api/live` | Last 50 transactions (all) |
| `GET` | `/api/fraud` | Last 50 fraudulent transactions |
| `GET` | `/api/stats` | System health + aggregate stats |
| `GET` | `/api/alerts/high_priority` | High-priority fraud alerts |
| `GET` | `/api/user/<id>/stats` | Per-user statistics |
| `GET` | `/api/explain/<tx_id>` | SHAP explanation for a transaction |
| `GET` | `/api/status` | Airflow + MLflow service status |
| `POST` | `/api/producer/start` | Start the Kafka producer |
| `POST` | `/api/producer/stop` | Stop the Kafka producer |
| `GET` | `/api/producer/status` | Producer running status |
| `POST` | `/api/upload_check` | Upload CSV/Excel for manual fraud check |
| `POST` | `/api/start` | Trigger `docker-compose up` from the app |

### Manual Fraud Check (File Upload)

Upload any transaction CSV/Excel to `/api/upload_check`.  
Required columns: `transaction_id`, `user_id`, `amount`, `timestamp`

```bash
curl -X POST http://localhost:3000/api/upload_check \
  -F "file=@manual_fraud_check_sample.csv"
```

---

## 🔍 Fraud Detection Rules

The real-time scoring combines ML model scores with rule-based logic:

| Rule | Condition | Flag |
|------|-----------|------|
| **High Velocity** | > 5 transactions in the same hour | ⚠️ Fraud |
| **Structuring** | Hourly aggregate > $2,000 | ⚠️ Fraud |
| **Card Testing** | Amount < $5 AND > 1 transaction/hour | ⚠️ Fraud |
| **High-Risk Hours** | 11 PM – 5 AM with amount > $1,000 or velocity > 2 | ⚠️ Fraud |
| **Limit Avoidance** | Amount between $900–$999.99 | ⚠️ Fraud |
| **High Value** | Single transaction > $4,500 | ⚠️ Fraud |
| **ML Score** | Ensemble score ≥ 0.15 (F2-optimised threshold) | ⚠️ Fraud |

---

## 📊 Monitoring

### Grafana Dashboards (http://localhost:3001)
- Default credentials: `admin / admin`
- Pre-provisioned **Redis dashboard** showing memory, ops/sec, connected clients

### Prometheus (http://localhost:9090)
- Scrapes Redis Exporter and internal Spark metrics
- Configured in `src/monitoring/prometheus.yml`

### Airflow (http://localhost:8081)
- Credentials: `airflow / airflow`
- DAG: `fraud_detection_training_enhanced` — trigger manually or schedule it

### MLflow (http://localhost:5000)
- Tracks all training runs, metrics, and model versions
- Artifacts stored in MinIO at `s3://models/`

---

## 📜 Scripts Reference

| Script | Purpose |
|--------|---------|
| `scripts/generate_mock_data.py` | Generate synthetic transaction CSV dataset |
| `scripts/train_and_upload.py` | Train model locally and upload to MinIO |
| `scripts/validate_model.py` | Validate model accuracy on a held-out set |
| `scripts/create_buckets.py` | Initialise MinIO buckets (`models`, `data`) |
| `scripts/init_services.py` | Health check and initialise all services |
| `scripts/sync_feedback.py` | Sync detected_frauds.csv to Airflow feedback loop |
| `scripts/verify_system.sh` | Full system health verification (Linux/macOS) |
| `scripts/verify_system.ps1` | Full system health verification (Windows) |
| `scripts/verify_monitoring.sh` | Check Prometheus + Grafana connectivity |
| `scripts/verify_phase2.py` | Verify Kafka + producer pipeline |
| `scripts/verify_phase3_internal.py` | Verify Spark internal streaming |
| `scripts/verify_phase3_ram_processing.py` | Verify RAM-volume dashboard pipeline |
| `scripts/verify_phase10.py` | Verify shadow/canary mode deployment |
| `scripts/generate_kafka_ssl.sh` | Generate SSL certificates for Kafka |
| `scripts/wait-for-it.sh` | Wait for a TCP service to be ready |

---

## 🔁 Feedback Loop

Frauds detected via the dashboard upload or Spark streaming are appended to `data/detected_frauds.csv`. The Airflow retraining DAG picks up this file as additional labelled fraud samples, so the model improves over time without manual labelling.

See [FEEDBACK_LOOP.md](FEEDBACK_LOOP.md) for the full architecture.

---

## 🧪 Running Tests

```bash
# Install test dependencies
pip install pytest pandas scikit-learn xgboost

# Run all tests
pytest tests/ -v
```

Test files:
- `tests/test_feature_engineering.py` — validates feature computation
- `tests/test_rules.py` — validates rule-based detection logic

---

## 📄 License

This project is intended for academic and educational use as part of a Big Data Analytics (BDA) course project.

---

## 👤 Author

**Arun Kumar Kokkanti**  
GitHub: [@arunkumar1701](https://github.com/arunkumar1701)
