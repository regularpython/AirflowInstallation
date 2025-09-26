
import time
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime


def task1():
    time.sleep(10)

    print('Hello world')


def task2():
    1/0
    print('Hello world')


def task3():
    time.sleep(10)
    print('Hello world')



# Define the DAG
with DAG(
    dag_id="my_first_dag",                 # Unique name for your DAG
    start_date=datetime(2025, 1, 1),       # When to start scheduling
    # schedule_interval="@daily",            # Run frequency (daily here)
    catchup=False                          # Do not run for past dates
) as dag:
    task_1 = PythonOperator(task_id="task1", python_callable=task1)
    task_2 = PythonOperator(task_id="task2", python_callable=task2)
    task_3 = PythonOperator(task_id="task3", python_callable=task3)

    task_1 >> task_2 >> task_3