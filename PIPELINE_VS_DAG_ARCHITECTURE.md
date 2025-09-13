# Understanding Pipelines vs DAGs in This Project

## Quick Answer

**No, we are NOT replacing the pipelines with DAGs**. The DAGs in the `dags/` folder are **orchestration wrappers** that call the actual pipelines in the `pipelines/` folder.

## Architecture Overview

```
Week 08/
├── pipelines/                    # 🔧 ACTUAL WORK (Business Logic)
│   ├── data_pipeline.py         # Data processing logic
│   ├── training_pipeline.py     # Model training logic
│   └── streaming_inference_pipeline.py  # Inference logic
│
└── dags/                        # 📅 ORCHESTRATION (Scheduling & Monitoring)
    ├── data_pipeline_dag.py     # Schedules & monitors data_pipeline.py
    ├── training_pipeline_dag.py # Schedules & monitors training_pipeline.py
    └── streaming_inference_dag.py # Schedules & monitors streaming_inference_pipeline.py
```

## How They Work Together

### Example: Data Pipeline

1. **Pipeline (`pipelines/data_pipeline.py`)** contains:
   ```python
   def data_pipeline(data_path, force_rebuild=False, output_format="both"):
       # Actual PySpark code
       # Data ingestion
       # Missing value handling
       # Feature engineering
       # Data splitting
       # etc.
   ```

2. **DAG (`dags/data_pipeline_dag.py`)** does:
   ```python
   def run_data_pipeline():
       # Import the pipeline
       from data_pipeline import data_pipeline
       
       # Execute it
       result = data_pipeline(
           data_path='data/raw/ChurnModelling.csv',
           force_rebuild=False,
           output_format="both"
       )
   ```

## Two Ways to Run

### 1. Direct Execution (Development/Testing)
```bash
# Run pipeline directly
make data-pipeline

# Or manually
python pipelines/data_pipeline.py
```

### 2. Via Airflow (Production/Scheduled)
```bash
# Start Airflow
make airflow-start

# Then trigger DAG from UI or CLI
make airflow-test-data-pipeline
```

## Benefits of This Architecture

| Aspect | Pipelines Only | Pipelines + DAGs |
|--------|----------------|------------------|
| **Scheduling** | Manual/Cron | Automated with UI |
| **Monitoring** | Log files | Web UI Dashboard |
| **Error Handling** | Basic try/catch | Retries, alerts, recovery |
| **Dependencies** | Manual coordination | Automatic task dependencies |
| **History** | Git commits | Full execution history |
| **Scalability** | Single machine | Distributed execution |

## When to Use Which

### Use Direct Pipeline Execution When:
- Developing new features
- Testing changes locally
- Running one-off data processing
- Debugging issues

### Use Airflow DAGs When:
- Running in production
- Need scheduled execution (daily, weekly, etc.)
- Managing complex workflows with dependencies
- Need monitoring and alerting
- Running distributed workloads

## Summary

Think of it this way:
- **Pipelines** = The actual workers doing the job
- **DAGs** = The managers scheduling and monitoring the workers

You still need both! The DAGs don't replace pipelines; they orchestrate them.

## Access Airflow

Once started, visit: **http://localhost:8080**
- Username: `admin`
- Password: `admin`

You'll see your three DAGs ready to run!
