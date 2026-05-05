from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd

def extract():
    df = pd.DataFrame({
        "id":[1,2,3],
        "value":[10,20,30]
    })
    df.to_csv("/opt/airflow/data/raw.csv", index=False)

def transform():
    df = pd.read_csv("/opt/airflow/data/raw.csv")
    df["value"] = df["value"] * 2
    df.to_csv("/opt/airflow/data/processed.csv", index=False)

def load():
    df = pd.read_csv("/opt/airflow/data/processed.csv")
    print("Loaded data:")
    print(df)

with DAG(
    dag_id="etl_pipeline",
    start_date=datetime(2024,1,1),
    schedule_interval="@daily",
    catchup=False
) as dag:

    t1 = PythonOperator(task_id="extract", python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="load", python_callable=load)

    t1 >> t2 >> t3
