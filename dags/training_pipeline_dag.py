"""
Training Pipeline DAG for PySpark MLlib Customer Churn Prediction

This DAG orchestrates the model training pipeline using Apache Airflow.
It wraps the existing pipelines/training_pipeline.py script.
"""

from datetime import datetime, timedelta
import os
import sys
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable
from airflow.sensors.filesystem import FileSensor

# Get project root (handle spaces in path properly)
PROJECT_ROOT = str(Path(__file__).parent.parent)
PYTHON_PATH = "python"
TRAINING_ENGINE = "pyspark"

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
    'training_pipeline_dag',
    default_args=default_args,
    description='PySpark MLlib Model Training Pipeline',
    schedule_interval='@weekly',  # Run weekly
    max_active_runs=1,
    tags=['pyspark', 'mllib', 'model-training', 'machine-learning']
)

def check_training_prerequisites():
    """Check if required training data exists."""
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Check if processed training data exists
    required_files = [
        'artifacts/data/X_train.csv',
        'artifacts/data/X_test.csv',
        'artifacts/data/Y_train.csv',
        'artifacts/data/Y_test.csv'
    ]
    
    missing_files = []
    for file_path in required_files:
        full_path = os.path.join(PROJECT_ROOT, file_path)
        if not os.path.exists(full_path):
            missing_files.append(file_path)
    
    if missing_files:
        logger.error(f"✗ Missing training data files: {missing_files}")
        raise FileNotFoundError(f"Missing training data files: {missing_files}. Run data pipeline first.")
    
    # Check if training script exists
    training_script = os.path.join(PROJECT_ROOT, 'pipelines', 'training_pipeline.py')
    if not os.path.exists(training_script):
        raise FileNotFoundError(f"Training script not found: {training_script}")
    
    logger.info("✓ Training prerequisites check passed")
    return True

def setup_training_environment():
    """Setup environment for training."""
    import sys
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Change to project directory
    os.chdir(PROJECT_ROOT)
    
    # Add project paths to Python path
    sys.path.insert(0, PROJECT_ROOT)
    sys.path.insert(0, os.path.join(PROJECT_ROOT, 'src'))
    sys.path.insert(0, os.path.join(PROJECT_ROOT, 'utils'))
    sys.path.insert(0, os.path.join(PROJECT_ROOT, 'pipelines'))
    
    # Set environment variables
    os.environ['PYTHONPATH'] = f"{PROJECT_ROOT}:{os.path.join(PROJECT_ROOT, 'src')}:{os.path.join(PROJECT_ROOT, 'utils')}:{os.path.join(PROJECT_ROOT, 'pipelines')}"
    os.environ['TRAINING_ENGINE'] = TRAINING_ENGINE
    
    logger.info(f"✓ Training environment setup completed (Engine: {TRAINING_ENGINE})")
    return True

def run_training_pipeline():
    """Execute the model training pipeline."""
    import sys
    import logging
    
    logger = logging.getLogger(__name__)
    
    try:
        # Import and run the training pipeline
        from training_pipeline import training_pipeline
        
        logger.info(f"Starting PySpark MLlib training pipeline (Engine: {TRAINING_ENGINE})...")
        
        # Get model configuration based on training engine
        if TRAINING_ENGINE == 'pyspark':
            model_params = {
                'numTrees': 100,
                'maxDepth': 10,
                'seed': 42
            }
            model_path = 'artifacts/models/airflow_spark_random_forest_model'
        else:
            model_params = {
                'n_estimators': 100,
                'max_depth': 10,
                'random_state': 42
            }
            model_path = 'artifacts/models/airflow_sklearn_model.joblib'
        
        # Execute the training pipeline
        result = training_pipeline(
            data_path='data/raw/ChurnModelling.csv',
            model_params=model_params,
            test_size=0.2,
            random_state=42,
            model_path=model_path,
            data_format='csv',
            training_engine=TRAINING_ENGINE
        )
        
        logger.info("✓ Training pipeline completed successfully")
        logger.info(f"Model saved to: {model_path}")
        logger.info(f"Training results: {result}")
        
        return {
            'model_path': model_path,
            'training_engine': TRAINING_ENGINE,
            'evaluation_results': result
        }
        
    except Exception as e:
        logger.error(f"✗ Training pipeline failed: {str(e)}")
        raise

def validate_training_outputs():
    """Validate that the training pipeline produced expected outputs."""
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Check for model outputs based on training engine
    if TRAINING_ENGINE == 'pyspark':
        model_path = os.path.join(PROJECT_ROOT, 'artifacts/models/airflow_spark_random_forest_model')
        if not os.path.exists(model_path):
            raise FileNotFoundError(f"PySpark model directory not found: {model_path}")
        
        # Check for PySpark model structure
        metadata_file = os.path.join(model_path, 'metadata')
        if not os.path.exists(metadata_file):
            raise FileNotFoundError(f"PySpark model metadata not found: {metadata_file}")
        
        logger.info("✓ PySpark MLlib model validation passed")
        
    else:
        model_file = os.path.join(PROJECT_ROOT, 'artifacts/models/airflow_sklearn_model.joblib')
        if not os.path.exists(model_file):
            raise FileNotFoundError(f"Scikit-learn model file not found: {model_file}")
        
        logger.info("✓ Scikit-learn model validation passed")
    
    # Check for MLflow artifacts (optional)
    mlruns_dir = os.path.join(PROJECT_ROOT, 'mlruns')
    if os.path.exists(mlruns_dir):
        logger.info("✓ MLflow tracking directory found")
    else:
        logger.warning("⚠ MLflow tracking directory not found")
    
    logger.info("✓ Training output validation completed")
    return True

def cleanup_old_models():
    """Clean up old model artifacts to save space (optional)."""
    import logging
    import shutil
    from datetime import datetime, timedelta
    
    logger = logging.getLogger(__name__)
    
    models_dir = os.path.join(PROJECT_ROOT, 'artifacts/models')
    if not os.path.exists(models_dir):
        logger.info("No models directory to clean up")
        return
    
    # Keep models from last 7 days only (example cleanup logic)
    cutoff_time = datetime.now() - timedelta(days=7)
    
    cleaned_count = 0
    for item in os.listdir(models_dir):
        item_path = os.path.join(models_dir, item)
        if os.path.isfile(item_path) or os.path.isdir(item_path):
            # Get modification time
            mod_time = datetime.fromtimestamp(os.path.getmtime(item_path))
            
            # Skip if it's a current model or recent
            if 'airflow_' in item or mod_time > cutoff_time:
                continue
            
            # Remove old model
            try:
                if os.path.isdir(item_path):
                    shutil.rmtree(item_path)
                else:
                    os.remove(item_path)
                cleaned_count += 1
                logger.info(f"Cleaned up old model: {item}")
            except Exception as e:
                logger.warning(f"Failed to clean up {item}: {str(e)}")
    
    logger.info(f"✓ Model cleanup completed - removed {cleaned_count} old models")
    return cleaned_count

# Define tasks
check_training_prerequisites_task = PythonOperator(
    task_id='check_training_prerequisites',
    python_callable=check_training_prerequisites,
    dag=dag
)

setup_training_environment_task = PythonOperator(
    task_id='setup_training_environment',
    python_callable=setup_training_environment,
    dag=dag
)

# Wait for training data to be available (file sensor)
wait_for_training_data = FileSensor(
    task_id='wait_for_training_data',
    filepath=os.path.join(PROJECT_ROOT, 'artifacts/data/X_train.csv'),
    fs_conn_id='fs_default',
    timeout=300,  # 5 minutes timeout
    poke_interval=30,  # Check every 30 seconds
    dag=dag
)

run_training_pipeline_task = PythonOperator(
    task_id='run_training_pipeline',
    python_callable=run_training_pipeline,
    dag=dag
)

validate_training_outputs_task = PythonOperator(
    task_id='validate_training_outputs',
    python_callable=validate_training_outputs,
    dag=dag
)

cleanup_old_models_task = PythonOperator(
    task_id='cleanup_old_models',
    python_callable=cleanup_old_models,
    dag=dag,
    trigger_rule='all_success'  # Only run if all previous tasks succeeded
)

# Alternative: Run training pipeline using BashOperator
run_training_pipeline_bash = BashOperator(
    task_id='run_training_pipeline_bash',
    bash_command=f"""
    cd {PROJECT_ROOT} && \
    export PYTHONPATH={PROJECT_ROOT}:{PROJECT_ROOT}/src:{PROJECT_ROOT}/utils:{PROJECT_ROOT}/pipelines && \
    export TRAINING_ENGINE={TRAINING_ENGINE} && \
    {PYTHON_PATH} pipelines/training_pipeline.py
    """,
    dag=dag
)

# Define task dependencies
check_training_prerequisites_task >> setup_training_environment_task >> wait_for_training_data >> run_training_pipeline_task >> validate_training_outputs_task >> cleanup_old_models_task

# Alternative flow using bash operator (commented out by default)
# check_training_prerequisites_task >> setup_training_environment_task >> wait_for_training_data >> run_training_pipeline_bash >> validate_training_outputs_task >> cleanup_old_models_task
