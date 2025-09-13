# README_AIRFLOW.md  

## 🚀 Airflow + PySpark Local Orchestration  

This guide explains how to add **Apache Airflow** orchestration to your existing PySpark/MLlib project. It runs entirely **locally** (no Docker, no Kubernetes) and orchestrates your existing pipeline scripts.  

Your current repo structure (kept as-is):  
```
.venv/
artifacts/
data/
docs/
mlruns/
pipelines/
  ├─ data_pipeline.py
  ├─ streaming_inference_pipeline.py
  └─ training_pipeline.py
src/
  ├─ __init__.py
  ├─ data_ingestion.py
  ├─ data_splitter.py
  ├─ feature_binning.py
  ├─ feature_encoding.py
  ├─ feature_scaling.py
  ├─ handle_missing_values.py
  ├─ model_building.py
  ├─ model_evaluation.py
  ├─ model_inference.py
  ├─ model_training.py
  ├─ outlier_detection.py
  ├─ spark_session.py
  └─ spark_utils.py
utils/
  ├─ config.py
  └─ mlflow_utils.py
config.yaml
Makefile
README.md
requirements.txt
```

### 🔹 New files added for Airflow  
```
.airflow/                      # Airflow state, logs, metadata DB
dags/
  ├─ data_pipeline_dag.py      # wraps pipelines/data_pipeline.py
  ├─ training_pipeline_dag.py  # wraps pipelines/training_pipeline.py
  └─ streaming_inference_dag.py# wraps pipelines/streaming_inference_pipeline.py
airflow_settings.yaml          # preconfigured Airflow connections/vars
README_AIRFLOW.md              # this file
```

---

## 1. Install and Initialize Airflow  

Use the convenient Makefile command:
```bash
make airflow-init
```

This will:
- Install Apache Airflow 2.x with Spark provider (stable)
- Initialize the Airflow database
- Create admin user (admin/admin)
- Copy DAGs to Airflow directory

### 🆕 Airflow 3.0 Upgrade (Optional)

Airflow 3.0 is available with new features like DAG versioning, React UI, and improved backfill support. To upgrade:

```bash
# Clean current installation
make airflow-clean

# Install Airflow 3.0
source .venv/bin/activate
export AIRFLOW_HOME="$(pwd)/.airflow"
pip install "apache-airflow>=3.0.0" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.0.6/constraints-3.9.txt"
pip install apache-airflow-providers-apache-spark

# Initialize
airflow db migrate
airflow users create -u admin -p admin -r Admin -e admin@example.com -f Admin -l User
mkdir -p .airflow/dags && cp dags/* .airflow/dags/
```

---

## 2. Start Airflow Services

Start both webserver and scheduler:
```bash
make airflow-start
```

Or start them separately:
```bash
# Terminal 1 - Webserver
make airflow-webserver

# Terminal 2 - Scheduler  
make airflow-scheduler
```

Visit **http://localhost:8080** → log in with `admin` / `admin`.  

---

## 3. Available DAGs  

Three DAGs are automatically created:

### 📊 Data Pipeline DAG (`data_pipeline_dag`)
- **Schedule**: Daily (`@daily`)
- **Tasks**:
  - `check_prerequisites` → Validate input data exists
  - `setup_environment` → Configure Python paths
  - `run_data_pipeline` → Execute `pipelines/data_pipeline.py`
  - `validate_outputs` → Confirm processed data was created

### 🤖 Training Pipeline DAG (`training_pipeline_dag`)  
- **Schedule**: Weekly (`@weekly`)
- **Tasks**:
  - `check_training_prerequisites` → Ensure processed data exists
  - `setup_training_environment` → Configure training environment
  - `wait_for_training_data` → File sensor for training data
  - `run_training_pipeline` → Execute `pipelines/training_pipeline.py`
  - `validate_training_outputs` → Confirm model was saved
  - `cleanup_old_models` → Remove old models to save space

### 🔮 Streaming Inference DAG (`streaming_inference_dag`)
- **Schedule**: Hourly (`@hourly`) 
- **Tasks**:
  - `check_inference_prerequisites` → Ensure model and encoders exist
  - `setup_inference_environment` → Configure inference environment
  - `wait_for_model` → File sensor for trained model
  - `create_sample_inference_data` → Generate test batch data
  - `run_single_inference` → Test single record inference
  - `run_batch_inference` → Process batch of records
  - `validate_inference_outputs` → Confirm predictions were generated

---

## 4. Running DAGs

### List all DAGs
```bash
make airflow-dags-list
```

### Test individual tasks
```bash
# Test data pipeline
make airflow-test-data-pipeline

# Test training pipeline  
make airflow-test-training-pipeline

# Test inference pipeline
make airflow-test-inference-pipeline
```

### Manual DAG triggers (via UI)
1. Go to http://localhost:8080
2. Click on a DAG name
3. Click "Trigger DAG" button
4. Monitor progress in Graph View

### Command line DAG operations
```bash
# Trigger a DAG run
export AIRFLOW_HOME=$(pwd)/.airflow
airflow dags trigger data_pipeline_dag

# Check DAG status
airflow dags state data_pipeline_dag 2025-01-01

# View task logs
airflow tasks logs data_pipeline_dag run_data_pipeline 2025-01-01
```

---

## 5. Configuration

### Airflow Variables (automatically set)
- `PROJECT_ROOT`: Path to your project directory
- `PYTHON_PATH`: Path to your Python executable
- `TRAINING_ENGINE`: "pyspark" or "sklearn"

### Airflow Connections (automatically created)
- `spark_default`: Local Spark connection for PySpark jobs

### Modify settings
Edit `airflow_settings.yaml` and re-import:
```bash
export AIRFLOW_HOME=$(pwd)/.airflow
airflow connections import airflow_settings.yaml
```

---

## 6. Outputs and Monitoring

### Pipeline Outputs
All outputs go to your usual locations:
- **Processed Data**: `artifacts/data/` (CSV + Parquet)
- **Trained Models**: `artifacts/models/` 
- **Predictions**: `artifacts/inference_batches/`
- **MLflow Tracking**: `mlruns/` directory
- **Encoders**: `artifacts/encode/`

### Airflow Monitoring
- **Web UI**: http://localhost:8080 (DAG status, logs, metrics)
- **Logs**: `.airflow/logs/` directory
- **Database**: `.airflow/airflow.db` (SQLite)

### Integration with MLflow
Your existing MLflow tracking continues to work:
```bash
make mlflow-ui  # View at http://localhost:5001
```

---

## 7. Production Features

### Dependency Management
DAGs automatically handle dependencies:
- Training pipeline waits for data pipeline completion
- Inference pipeline waits for trained model availability
- File sensors ensure prerequisites exist

### Error Handling
- Tasks retry once on failure (5-minute delay)
- Comprehensive logging and validation
- Cleanup tasks for old artifacts

### Scheduling
- **Data Pipeline**: Daily (processes new data)
- **Training Pipeline**: Weekly (retrains models) 
- **Inference Pipeline**: Hourly (batch predictions)

### Scalability Ready
- Tasks use PythonOperator (in-process) by default
- BashOperator alternatives provided for isolation
- Easy to switch to SparkSubmitOperator for distributed execution

---

## 8. Troubleshooting

### Reset Airflow
```bash
make airflow-clean
make airflow-init
```

### Check DAG parsing errors
```bash
export AIRFLOW_HOME=$(pwd)/.airflow
airflow dags list-import-errors
```

### View task logs
```bash
# Via command line
airflow tasks logs <dag_id> <task_id> <execution_date>

# Via web UI
http://localhost:8080 → DAG → Task → Logs
```

### Common issues
- **Port 8080 in use**: Kill existing processes or use different port
- **Python path issues**: Check `PROJECT_ROOT` variable in Airflow UI
- **Permission errors**: Ensure `.airflow/` directory is writable

---

## ✅ Quick Start

```bash
# 1. Initialize Airflow
make airflow-init

# 2. Start services  
make airflow-start

# 3. Open browser
open http://localhost:8080

# 4. Login with admin/admin

# 5. Enable your DAGs and trigger them!
```

Your PySpark MLlib pipeline is now orchestrated with Apache Airflow! 🎉

---

## 🎓 Educational Benefits

Students can now learn:
- **Workflow Orchestration**: How to manage complex ML pipelines
- **Dependency Management**: Task dependencies and data lineage
- **Monitoring & Observability**: Pipeline health and performance tracking
- **Production Patterns**: Scheduling, retries, and error handling
- **Integration**: Combining Airflow + PySpark + MLflow seamlessly
