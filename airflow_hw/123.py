from airflow import DAG
from airflow.operators.python import PythonOperator
from modules.pipeline import pipeline
from modules.predict import predict
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 3, 13),
    'retries': 0
}

with DAG(
    dag_id='hw_pipeline',
    default_args=default_args,
    schedule_interval=None,
    catchup=False
) as dag:

    train_model = PythonOperator(
        task_id='pipeline',
        python_callable=pipeline
    )

    make_prediction = PythonOperator(
        task_id='predict',
        python_callable=predict
    )

    train_model >> make_prediction