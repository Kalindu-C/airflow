"""
Data Pipeline DAG for PySpark MLlib Customer Churn Prediction

This DAG orchestrates the data preprocessing pipeline using Apache Airflow.
It wraps the existing pipelines/data_pipeline.py script.
"""

from datetime import datetime, timedelta
import os
import sys
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable

# Get project root (handle spaces in path properly)
# When running in Airflow, __file__ is in .airflow/dags/, so we need to go up 3 levels
PROJECT_ROOT = str(Path(__file__).parent.parent.parent)
VENV_PYTHON = str(Path(PROJECT_ROOT) / ".venv" / "bin" / "python")
PYTHON_PATH = "python"

# Default arguments for the DAG
default_args = {
    'owner': 'ml-engineering-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'catchup': False
}

# Create the DAG
dag = DAG(
        'data_pipeline_dag',
        default_args=default_args,
        description='PySpark MLlib Data Preprocessing Pipeline',
        schedule_interval='@daily',  # Run daily
        max_active_runs=1,
        tags=['pyspark', 'mllib', 'data-preprocessing', 'etl']
        )

def check_prerequisites():
    """Check if required files and directories exist."""
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Check if data file exists
    data_file = os.path.join(PROJECT_ROOT, 'data', 'raw', 'ChurnModelling.csv')
    if not os.path.exists(data_file):
        raise FileNotFoundError(f"Data file not found: {data_file}")
    
    # Check if config file exists
    config_file = os.path.join(PROJECT_ROOT, 'config.yaml')
    if not os.path.exists(config_file):
        raise FileNotFoundError(f"Config file not found: {config_file}")
    
    # Check if pipeline script exists
    pipeline_script = os.path.join(PROJECT_ROOT, 'pipelines', 'data_pipeline.py')
    if not os.path.exists(pipeline_script):
        raise FileNotFoundError(f"Pipeline script not found: {pipeline_script}")
    
    logger.info("✓ All prerequisites check passed")
    return True

def setup_environment():
    """Setup environment variables and paths."""
    import sys
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Add project paths to Python path
    sys.path.insert(0, PROJECT_ROOT)
    sys.path.insert(0, os.path.join(PROJECT_ROOT, 'src'))
    sys.path.insert(0, os.path.join(PROJECT_ROOT, 'utils'))
    
    # Set environment variables
    os.environ['PYTHONPATH'] = f"{PROJECT_ROOT}:{os.path.join(PROJECT_ROOT, 'src')}:{os.path.join(PROJECT_ROOT, 'utils')}"
    
    logger.info("✓ Environment setup completed")
    return True

def run_data_pipeline():
    """Execute the data preprocessing pipeline."""
    import sys
    import logging
    
    logger = logging.getLogger(__name__)
    
    try:
        # Change to project directory
        os.chdir(PROJECT_ROOT)
        
        # Import and run the data pipeline
        sys.path.insert(0, os.path.join(PROJECT_ROOT, 'pipelines'))
        from data_pipeline import data_pipeline
        
        logger.info("Starting PySpark data pipeline execution...")
        
        # Execute the pipeline
        result = data_pipeline(
                            data_path='data/raw/ChurnModelling.csv',
                            force_rebuild=False,
                            output_format="both"  # Save both CSV and Parquet
                            )
        
        logger.info("✓ Data pipeline completed successfully")
        logger.info(f"Pipeline result: {result}")
        
        return result
        
    except Exception as e:
        logger.error(f"✗ Data pipeline failed: {str(e)}")
        raise

# Define tasks
check_prerequisites_task = PythonOperator(
    task_id='check_prerequisites',
    python_callable=check_prerequisites,
    dag=dag
)

setup_environment_task = PythonOperator(
    task_id='setup_environment',
    python_callable=setup_environment,
    dag=dag
)

# Alternative: Run data pipeline using BashOperator (more isolated)
run_data_pipeline_bash = BashOperator(
    task_id='run_data_pipeline_bash',
    bash_command=f"""
    cd "{PROJECT_ROOT}" && \
    export PYTHONPATH="{PROJECT_ROOT}:{PROJECT_ROOT}/src:{PROJECT_ROOT}/utils" && \
    "{VENV_PYTHON}" -c "
import sys
import os
sys.path.insert(0, os.path.join('{PROJECT_ROOT}', 'pipelines'))
from data_pipeline import data_pipeline
result = data_pipeline(
    data_path='data/raw/ChurnModelling.csv',
    force_rebuild=False,
    output_format='both'
)
print('✓ Data pipeline completed successfully')
print(f'Pipeline result: {{result}}')
"
    """,
    dag=dag
)

# Run data pipeline using PythonOperator (in-process)
run_data_pipeline_task = PythonOperator(
    task_id='run_data_pipeline',
    python_callable=run_data_pipeline,
    dag=dag
)

def validate_outputs():
    """Validate that the data pipeline produced expected outputs."""
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Check for expected output files
    expected_files = [
        'artifacts/data/X_train.csv',
        'artifacts/data/X_test.csv', 
        'artifacts/data/Y_train.csv',
        'artifacts/data/Y_test.csv',
        'artifacts/data/X_train.parquet',
        'artifacts/data/X_test.parquet',
        'artifacts/data/Y_train.parquet', 
        'artifacts/data/Y_test.parquet'
    ]
    
    missing_files = []
    for file_path in expected_files:
        full_path = os.path.join(PROJECT_ROOT, file_path)
        if not os.path.exists(full_path):
            missing_files.append(file_path)
    
    if missing_files:
        logger.error(f"✗ Missing output files: {missing_files}")
        raise FileNotFoundError(f"Missing output files: {missing_files}")
    
    logger.info("✓ All expected output files found")
    
    # Check encoders
    encoder_files = ['artifacts/encode/Gender_encoder.json', 'artifacts/encode/Geography_encoder.json']
    for encoder_file in encoder_files:
        full_path = os.path.join(PROJECT_ROOT, encoder_file)
        if not os.path.exists(full_path):
            logger.warning(f"⚠ Encoder file not found: {encoder_file}")
    
    logger.info("✓ Data pipeline output validation completed")
    return True

validate_outputs_task = PythonOperator(
    task_id='validate_outputs',
    python_callable=validate_outputs,
    dag=dag
)

# Define task dependencies (using bash operator for better isolation)
check_prerequisites_task >> setup_environment_task >> run_data_pipeline_bash >> validate_outputs_task

# Alternative flow using python operator (commented out by default)
# check_prerequisites_task >> setup_environment_task >> run_data_pipeline_task >> validate_outputs_task
