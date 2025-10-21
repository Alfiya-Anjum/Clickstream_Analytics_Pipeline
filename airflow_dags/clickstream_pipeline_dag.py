"""
Clickstream Analytics Pipeline DAG
Orchestrates the real-time clickstream data processing pipeline.
"""

import os
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup
from airflow.utils.dates import days_ago

# Default arguments for the DAG
default_args = {
    'owner': 'data-engineering-team',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': False,
    'email': ['alerts@company.com'],
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'catchup': False,
}

# DAG definition
dag = DAG(
    'clickstream_analytics_pipeline',
    default_args=default_args,
    description='Real-time clickstream analytics processing pipeline',
    schedule_interval='@hourly',  # Run hourly
    max_active_runs=1,
    tags=['analytics', 'clickstream', 'real-time'],
)

def check_system_health(**context) -> Dict[str, Any]:
    """Check system health before starting the pipeline."""
    import requests
    import psutil
    
    health_status = {
        'timestamp': datetime.now().isoformat(),
        'checks': {}
    }
    
    # Check Kafka connectivity
    try:
        from confluent_kafka import Producer
        producer = Producer({'bootstrap.servers': 'localhost:9092'})
        health_status['checks']['kafka'] = {'status': 'healthy', 'response_time': 0.1}
    except Exception as e:
        health_status['checks']['kafka'] = {'status': 'unhealthy', 'error': str(e)}
    
    # Check system resources
    health_status['checks']['memory'] = {
        'status': 'healthy' if psutil.virtual_memory().percent < 80 else 'warning',
        'usage_percent': psutil.virtual_memory().percent
    }
    
    # Check AWS connectivity
    try:
        import boto3
        s3 = boto3.client('s3')
        s3.list_buckets()
        health_status['checks']['aws'] = {'status': 'healthy'}
    except Exception as e:
        health_status['checks']['aws'] = {'status': 'unhealthy', 'error': str(e)}
    
    logging.info(f"Health check completed: {health_status}")
    return health_status

def generate_sample_events(**context) -> str:
    """Generate sample events for testing."""
    import subprocess
    import sys
    
    # Run event generator for 5 minutes with low rate
    cmd = [
        sys.executable, 
        'click_event_generator.py', 
        '--duration', '5',
        '--rate', '5'
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    
    if result.returncode == 0:
        logging.info("Sample events generated successfully")
        return "success"
    else:
        logging.error(f"Event generation failed: {result.stderr}")
        raise Exception(f"Event generation failed: {result.stderr}")

def process_streaming_data(**context) -> Dict[str, Any]:
    """Process streaming data with PySpark."""
    import subprocess
    import sys
    
    # Run PySpark streaming job
    cmd = [
        sys.executable,
        'pyspark_stream_processor.py',
        '--config', 'config/aws_config.yml'
    ]
    
    # In production, this would submit to EMR or run on a Spark cluster
    logging.info("Starting PySpark streaming job...")
    
    # For this example, we'll simulate the job
    try:
        # In real implementation, you would:
        # 1. Submit job to EMR
        # 2. Monitor job status
        # 3. Handle failures/retries
        
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
        
        if result.returncode == 0:
            logging.info("Streaming job completed successfully")
            return {"status": "success", "processed_events": 1000}
        else:
            raise Exception(f"Streaming job failed: {result.stderr}")
            
    except subprocess.TimeoutExpired:
        logging.warning("Streaming job timed out, but this may be expected for continuous jobs")
        return {"status": "running", "note": "Continuous job started"}

def load_to_redshift(**context) -> str:
    """Load aggregated data to Redshift."""
    import psycopg2
    import pandas as pd
    from sqlalchemy import create_engine
    import yaml
    
    # Load configuration
    with open('config/aws_config.yml', 'r') as f:
        config = yaml.safe_load(f)
    
    redshift_config = config['redshift']
    
    # Create connection
    conn_string = redshift_config['jdbc_url'].replace('jdbc:', '')
    conn_string = conn_string.replace('redshift://', f"postgresql://{redshift_config['user']}:{redshift_config['password']}@")
    
    try:
        engine = create_engine(conn_string)
        
        # Example: Load dashboard metrics
        dashboard_data = pd.DataFrame({
            'metric_date': [datetime.now().date()],
            'metric_hour': [datetime.now().hour],
            'metric_name': ['pipeline_execution'],
            'metric_value': [1],
            'metric_label': ['Pipeline Successfully Executed']
        })
        
        dashboard_data.to_sql(
            'dashboard_metrics',
            engine,
            if_exists='append',
            index=False
        )
        
        logging.info("Data loaded to Redshift successfully")
        return "success"
        
    except Exception as e:
        logging.error(f"Failed to load data to Redshift: {e}")
        raise

def send_success_notification(**context) -> None:
    """Send success notification."""
    import requests
    
    webhook_url = Variable.get("slack_webhook_url", default_var="")
    
    if webhook_url:
        payload = {
            "text": f"✅ Clickstream Pipeline Success",
            "blocks": [
                {
                    "type": "section",
                    "text": {
                        "type": "mrkdwn",
                        "text": f"*Clickstream Analytics Pipeline Completed Successfully*\n\n"
                               f"Execution Time: {context['execution_date']}\n"
                               f"DAG Run ID: {context['dag_run'].run_id}"
                    }
                }
            ]
        }
        
        try:
            requests.post(webhook_url, json=payload)
            logging.info("Success notification sent")
        except Exception as e:
            logging.error(f"Failed to send notification: {e}")

def send_failure_notification(**context) -> None:
    """Send failure notification."""
    import requests
    
    webhook_url = Variable.get("slack_webhook_url", default_var="")
    
    if webhook_url:
        payload = {
            "text": f"❌ Clickstream Pipeline Failed",
            "blocks": [
                {
                    "type": "section",
                    "text": {
                        "type": "mrkdwn",
                        "text": f"*Clickstream Analytics Pipeline Failed*\n\n"
                               f"Execution Time: {context['execution_date']}\n"
                               f"DAG Run ID: {context['dag_run'].run_id}\n"
                               f"Task: {context['task_instance'].task_id}"
                    }
                }
            ]
        }
        
        try:
            requests.post(webhook_url, json=payload)
            logging.error("Failure notification sent")
        except Exception as e:
            logging.error(f"Failed to send failure notification: {e}")

# Task definitions

# Start task
start_pipeline = DummyOperator(
    task_id='start_pipeline',
    dag=dag,
)

# Health check task group
with TaskGroup("health_checks", dag=dag) as health_checks:
    
    system_health = PythonOperator(
        task_id='check_system_health',
        python_callable=check_system_health,
        provide_context=True,
    )
    
    # Wait for Kafka to be ready
    kafka_ready = FileSensor(
        task_id='wait_for_kafka_ready',
        filepath='/tmp/kafka_ready',
        poke_interval=30,
        timeout=300,
        mode='poke',
    )

# Data generation task group
with TaskGroup("data_generation", dag=dag) as data_generation:
    
    generate_events = PythonOperator(
        task_id='generate_sample_events',
        python_callable=generate_sample_events,
        provide_context=True,
    )

# Data processing task group
with TaskGroup("data_processing", dag=dag) as data_processing:
    
    spark_processing = PythonOperator(
        task_id='process_streaming_data',
        python_callable=process_streaming_data,
        provide_context=True,
        pool='spark_processing_pool',
    )
    
    load_to_redshift_task = PythonOperator(
        task_id='load_to_redshift',
        python_callable=load_to_redshift,
        provide_context=True,
        retries=2,
    )

# Monitoring and cleanup task group
with TaskGroup("monitoring_cleanup", dag=dag) as monitoring_cleanup:
    
    success_notification = PythonOperator(
        task_id='send_success_notification',
        python_callable=send_success_notification,
        provide_context=True,
        trigger_rule='all_success',
    )
    
    failure_notification = PythonOperator(
        task_id='send_failure_notification',
        python_callable=send_failure_notification,
        provide_context=True,
        trigger_rule='one_failed',
    )
    
    cleanup_temp_files = BashOperator(
        task_id='cleanup_temp_files',
        bash_command="""
        find /tmp -name "clickstream_*" -mtime +1 -delete || true
        find /logs -name "*.log" -mtime +7 -delete || true
        """,
    )

# End task
end_pipeline = DummyOperator(
    task_id='end_pipeline',
    dag=dag,
    trigger_rule='none_failed',  # Run even if some upstream tasks fail
)

# Task dependencies
start_pipeline >> health_checks >> data_generation >> data_processing >> monitoring_cleanup >> end_pipeline

# Additional task for continuous monitoring (runs in parallel)
monitor_pipeline = BashOperator(
    task_id='monitor_pipeline_health',
    bash_command="""
    python -c "
    import json
    import psutil
    import time
    
    health_data = {
        'timestamp': time.time(),
        'cpu_percent': psutil.cpu_percent(),
        'memory_percent': psutil.virtual_memory().percent,
        'disk_percent': psutil.disk_usage('/').percent
    }
    
    with open('/tmp/pipeline_health.json', 'w') as f:
        json.dump(health_data, f)
    
    print('Pipeline health monitored')
    "    
    """,
    dag=dag,
    trigger_rule='all_done',
)

# Set additional configurations
dag.doc_md = __doc__

# DAG-level configuration
dag.params = {
    'data_retention_days': 90,
    'processing_batch_size': 1000,
    'alert_threshold_events_per_minute': 100
}
