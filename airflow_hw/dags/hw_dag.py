import datetime as dt
import os
import sys
from airflow.providers.standard.operators.bash import BashOperator
from airflow.models import DAG
from airflow.providers.standard.operators.python import PythonOperator

# Путь к проекту внутри Docker
PROJECT_PATH = '/opt/airflow'
os.environ['PROJECT_PATH'] = PROJECT_PATH
sys.path.insert(0, os.path.join(PROJECT_PATH, 'modules'))  # чтобы импорты работали

from pipeline import pipeline
from predict import predict

args = {
    'owner': 'airflow',
    'start_date': dt.datetime(2022, 6, 10),
    'retries': 1,
    'retry_delay': dt.timedelta(minutes=1),
    'depends_on_past': False,
}

with DAG(
        dag_id='car_price_prediction_1',
        schedule='0 15 * * *',  # airflow 2.6+ использует schedule вместо schedule_interval
        default_args=args,
        catchup=False
) as dag:

    first_task = BashOperator(
        task_id='welcome',
        bash_command='echo "Welcome to the Airflow DAG!"'
    )

    pipeline_task = PythonOperator(
        task_id='pipeline',
        python_callable=pipeline,
    )

    predict_task = PythonOperator(
        task_id='predict',
        python_callable=predict,
    )

    # Последовательность задач
    first_task >> pipeline_task >> predict_task