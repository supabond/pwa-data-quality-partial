from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG('test_dag', start_date=datetime(2024, 1, 1)) as dag:
    task1 = BashOperator(task_id='echo_hello', bash_command='echo "Hello from Airflow!"')