from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
import pandas as pd
import psycopg2
import os

# Default DAG arguments
default_args = {
    'owner': 'data_engineer',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define DAG
dag = DAG(
    'sales_data_pipeline',
    default_args=default_args,
    description='Basic ETL pipeline with dbt transformation',
    schedule='@daily',
    start_date=datetime(2024, 1, 15),
    catchup=False,
)

# Task 1: Load CSV to PostgreSQL
def load_csv_to_postgres():
    """Load CSV file to raw.sales_data table"""
    # Change this path to your actual CSV location
    csv_path ='/opt/airflow/sales_sample.csv'
    
    df = pd.read_csv(csv_path)
    
    conn = psycopg2.connect(
        host='postgres',
        database='data_engineering_exercise',
        user='postgres',
        password='123456',  # Change this to your PostgreSQL password
        port=5432
    )
    
    cursor = conn.cursor()
    cursor.execute("CREATE SCHEMA IF NOT EXISTS raw;") 
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS raw.sales_data (
            id SERIAL PRIMARY KEY,
            product_name VARCHAR(255),
            category VARCHAR(255),
            price DECIMAL,
            quantity_sold INTEGER,
            sale_date DATE,
            region VARCHAR(100)
        );
    """)
    cursor.execute("SET search_path TO raw, public;")
    for _, row in df.iterrows():
        insert_query = """
        INSERT INTO raw.sales_data 
        (product_name, category, price, quantity_sold, sale_date, region)
        VALUES (%s, %s, %s, %s, %s, %s)
        """
        cursor.execute(insert_query, tuple(row))
    
    conn.commit()
    cursor.close()
    conn.close()
    print(f"Loaded {len(df)} rows to PostgreSQL")

# Define Tasks
load_task = PythonOperator(
    task_id='load_csv_to_postgres',
    python_callable=load_csv_to_postgres,
    dag=dag,
)

# Task 2: Run dbt models
dbt_run_task = BashOperator(
    task_id='run_dbt_models',
    bash_command='cd /opt/airflow/sales_analytics && dbt run --profiles-dir .',
    dag=dag,
)

# Task 3: Run dbt tests (optional)
dbt_test_task = BashOperator(
    task_id='run_dbt_tests',
    bash_command='cd /opt/airflow/sales_analytics && dbt test --profiles-dir .',
    dag=dag,
)

# Set task dependencies
load_task >> dbt_run_task >> dbt_test_task