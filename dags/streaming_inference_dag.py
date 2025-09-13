"""
Streaming Inference DAG for PySpark MLlib Customer Churn Prediction

This DAG orchestrates the inference pipeline using Apache Airflow.
It wraps the existing pipelines/streaming_inference_pipeline.py script.
"""

from datetime import datetime, timedelta
import os
import json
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
    'retry_delay': timedelta(minutes=2),
    'catchup': False
}

# Create the DAG
dag = DAG(
    'streaming_inference_dag',
    default_args=default_args,
    description='PySpark MLlib Streaming Inference Pipeline',
    schedule_interval='@hourly',  # Run hourly
    max_active_runs=1,
    tags=['pyspark', 'mllib', 'inference', 'real-time']
)

def check_inference_prerequisites():
    """Check if required model and encoders exist."""
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Check for model based on training engine
    if TRAINING_ENGINE == 'pyspark':
        model_path = os.path.join(PROJECT_ROOT, 'artifacts/models/airflow_spark_random_forest_model')
        if not os.path.exists(model_path):
            # Fallback to default PySpark model
            model_path = os.path.join(PROJECT_ROOT, 'artifacts/models/spark_random_forest_model')
            if not os.path.exists(model_path):
                raise FileNotFoundError(f"PySpark model not found. Train model first.")
    else:
        model_path = os.path.join(PROJECT_ROOT, 'artifacts/models/airflow_sklearn_model.joblib')
        if not os.path.exists(model_path):
            # Fallback to default sklearn model
            model_path = os.path.join(PROJECT_ROOT, 'artifacts/models/churn_analysis.joblib')
            if not os.path.exists(model_path):
                raise FileNotFoundError(f"Scikit-learn model not found. Train model first.")
    
    # Check for encoders
    encoder_dir = os.path.join(PROJECT_ROOT, 'artifacts/encode')
    if not os.path.exists(encoder_dir):
        raise FileNotFoundError(f"Encoders directory not found: {encoder_dir}. Run data pipeline first.")
    
    required_encoders = ['Gender_encoder.json', 'Geography_encoder.json']
    for encoder in required_encoders:
        encoder_path = os.path.join(encoder_dir, encoder)
        if not os.path.exists(encoder_path):
            logger.warning(f"⚠ Encoder not found: {encoder}")
    
    # Check if inference script exists
    inference_script = os.path.join(PROJECT_ROOT, 'pipelines', 'streaming_inference_pipeline.py')
    if not os.path.exists(inference_script):
        raise FileNotFoundError(f"Inference script not found: {inference_script}")
    
    logger.info("✓ Inference prerequisites check passed")
    logger.info(f"Using model: {model_path}")
    return True

def setup_inference_environment():
    """Setup environment for inference."""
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
    
    logger.info("✓ Inference environment setup completed")
    return True

def create_sample_inference_data():
    """Create sample data for inference testing."""
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Sample customer data for inference
    sample_data = {
        "RowNumber": 1,
        "CustomerId": 15634602,
        "Firstname": "Grace",
        "Lastname": "Williams", 
        "CreditScore": 619,
        "Geography": "France",
        "Gender": "Female",
        "Age": 42,
        "Tenure": 2,
        "Balance": 0,
        "NumOfProducts": 1,
        "HasCrCard": 1,
        "IsActiveMember": 1,
        "EstimatedSalary": 101348.88
    }
    
    # Save sample data to file for batch inference
    sample_file = os.path.join(PROJECT_ROOT, 'artifacts/inference_batches/airflow_sample_batch.json')
    os.makedirs(os.path.dirname(sample_file), exist_ok=True)
    
    # Create batch of sample records
    batch_data = [sample_data for _ in range(5)]  # 5 identical records for testing
    
    with open(sample_file, 'w') as f:
        json.dump(batch_data, f, indent=2)
    
    logger.info(f"✓ Sample inference data created: {sample_file}")
    logger.info(f"Batch size: {len(batch_data)} records")
    
    return sample_file

def run_single_inference():
    """Run inference on a single sample record."""
    import sys
    import logging
    
    logger = logging.getLogger(__name__)
    
    try:
        # Import inference components
        from streaming_inference_pipeline import initialize_inference_system, streaming_inference
        
        logger.info("Initializing inference system...")
        
        # Determine model path based on training engine
        if TRAINING_ENGINE == 'pyspark':
            model_path = 'artifacts/models/airflow_spark_random_forest_model'
            if not os.path.exists(os.path.join(PROJECT_ROOT, model_path)):
                model_path = 'artifacts/models/spark_random_forest_model'
        else:
            model_path = 'artifacts/models/airflow_sklearn_model.joblib'
            if not os.path.exists(os.path.join(PROJECT_ROOT, model_path)):
                model_path = 'artifacts/models/churn_analysis.joblib'
        
        # Initialize inference system
        inference = initialize_inference_system(
            model_path=model_path,
            encoders_path='artifacts/encode'
        )
        
        # Sample customer data
        sample_data = {
            "RowNumber": 1,
            "CustomerId": 15634602,
            "Firstname": "Grace",
            "Lastname": "Williams",
            "CreditScore": 619,
            "Geography": "France", 
            "Gender": "Female",
            "Age": 42,
            "Tenure": 2,
            "Balance": 0,
            "NumOfProducts": 1,
            "HasCrCard": 1,
            "IsActiveMember": 1,
            "EstimatedSalary": 101348.88
        }
        
        logger.info("Running inference on sample data...")
        
        # Make prediction
        result = streaming_inference(inference, sample_data)
        
        logger.info("✓ Inference completed successfully")
        logger.info(f"Prediction result: {result}")
        
        return {
            'model_path': model_path,
            'training_engine': TRAINING_ENGINE,
            'prediction_result': result,
            'sample_data': sample_data
        }
        
    except Exception as e:
        logger.error(f"✗ Inference failed: {str(e)}")
        raise

def run_batch_inference():
    """Run inference on a batch of records."""
    import sys
    import logging
    import json
    
    logger = logging.getLogger(__name__)
    
    try:
        # Import inference components
        from streaming_inference_pipeline import initialize_inference_system, streaming_inference
        
        # Determine model path
        if TRAINING_ENGINE == 'pyspark':
            model_path = 'artifacts/models/airflow_spark_random_forest_model'
            if not os.path.exists(os.path.join(PROJECT_ROOT, model_path)):
                model_path = 'artifacts/models/spark_random_forest_model'
        else:
            model_path = 'artifacts/models/airflow_sklearn_model.joblib'
            if not os.path.exists(os.path.join(PROJECT_ROOT, model_path)):
                model_path = 'artifacts/models/churn_analysis.joblib'
        
        # Initialize inference system
        inference = initialize_inference_system(
            model_path=model_path,
            encoders_path='artifacts/encode'
        )
        
        # Load batch data
        batch_file = os.path.join(PROJECT_ROOT, 'artifacts/inference_batches/airflow_sample_batch.json')
        
        if not os.path.exists(batch_file):
            logger.warning("Batch file not found, using single sample")
            return run_single_inference()
        
        with open(batch_file, 'r') as f:
            batch_data = json.load(f)
        
        logger.info(f"Running batch inference on {len(batch_data)} records...")
        
        # Process batch
        results = []
        for i, record in enumerate(batch_data):
            try:
                result = streaming_inference(inference, record)
                results.append({
                    'record_id': i,
                    'prediction': result,
                    'customer_id': record.get('CustomerId', f'unknown_{i}')
                })
            except Exception as e:
                logger.error(f"Failed to process record {i}: {str(e)}")
                results.append({
                    'record_id': i,
                    'error': str(e),
                    'customer_id': record.get('CustomerId', f'unknown_{i}')
                })
        
        # Save results
        results_file = os.path.join(PROJECT_ROOT, 'artifacts/inference_batches/airflow_batch_results.json')
        with open(results_file, 'w') as f:
            json.dump(results, f, indent=2)
        
        logger.info(f"✓ Batch inference completed - {len(results)} records processed")
        logger.info(f"Results saved to: {results_file}")
        
        return {
            'model_path': model_path,
            'training_engine': TRAINING_ENGINE,
            'batch_size': len(batch_data),
            'results_file': results_file,
            'processed_count': len(results)
        }
        
    except Exception as e:
        logger.error(f"✗ Batch inference failed: {str(e)}")
        raise

def validate_inference_outputs():
    """Validate inference outputs."""
    import logging
    
    logger = logging.getLogger(__name__)
    
    # Check for batch results
    results_file = os.path.join(PROJECT_ROOT, 'artifacts/inference_batches/airflow_batch_results.json')
    if os.path.exists(results_file):
        with open(results_file, 'r') as f:
            results = json.load(f)
        
        logger.info(f"✓ Found batch results with {len(results)} records")
        
        # Check result format
        for result in results[:3]:  # Check first 3 results
            if 'prediction' in result:
                prediction = result['prediction']
                if 'Status' in prediction and 'Confidence' in prediction:
                    logger.info(f"✓ Valid prediction format: {prediction}")
                else:
                    logger.warning(f"⚠ Invalid prediction format: {prediction}")
    else:
        logger.warning("⚠ No batch results file found")
    
    logger.info("✓ Inference output validation completed")
    return True

# Define tasks
check_inference_prerequisites_task = PythonOperator(
    task_id='check_inference_prerequisites',
    python_callable=check_inference_prerequisites,
    dag=dag
)

setup_inference_environment_task = PythonOperator(
    task_id='setup_inference_environment', 
    python_callable=setup_inference_environment,
    dag=dag
)

# Wait for model to be available
wait_for_model = FileSensor(
    task_id='wait_for_model',
    filepath=os.path.join(PROJECT_ROOT, 'artifacts/models/'),
    fs_conn_id='fs_default',
    timeout=600,  # 10 minutes timeout
    poke_interval=60,  # Check every minute
    dag=dag
)

create_sample_data_task = PythonOperator(
    task_id='create_sample_inference_data',
    python_callable=create_sample_inference_data,
    dag=dag
)

run_single_inference_task = PythonOperator(
    task_id='run_single_inference',
    python_callable=run_single_inference,
    dag=dag
)

run_batch_inference_task = PythonOperator(
    task_id='run_batch_inference',
    python_callable=run_batch_inference,
    dag=dag
)

validate_inference_outputs_task = PythonOperator(
    task_id='validate_inference_outputs',
    python_callable=validate_inference_outputs,
    dag=dag
)

# Alternative: Run inference using BashOperator
run_inference_bash = BashOperator(
    task_id='run_inference_bash',
    bash_command=f"""
    cd {PROJECT_ROOT} && \
    export PYTHONPATH={PROJECT_ROOT}:{PROJECT_ROOT}/src:{PROJECT_ROOT}/utils:{PROJECT_ROOT}/pipelines && \
    {PYTHON_PATH} pipelines/streaming_inference_pipeline.py
    """,
    dag=dag
)

# Define task dependencies
check_inference_prerequisites_task >> setup_inference_environment_task >> wait_for_model >> create_sample_data_task >> [run_single_inference_task, run_batch_inference_task] >> validate_inference_outputs_task

# Alternative flow using bash operator (commented out by default)
# check_inference_prerequisites_task >> setup_inference_environment_task >> wait_for_model >> run_inference_bash >> validate_inference_outputs_task
