from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import pandas as pd

def test_postgres_connection():
    hook = PostgresHook(postgres_conn_id='training_postgres')
    hook.run("SELECT 1")
    print("Connexion PostgreSQL OK")

def read_transform_load():
    filepath = '/opt/airflow/data/incoming/Walmart_Sales.csv'
    df = pd.read_csv(filepath)
    print(f"Fichier: {filepath}, Lignes: {len(df)}")
    df.columns = [c.lower() for c in df.columns]
    df = df.rename(columns={'date': 'sale_date'})
    df['sale_date'] = pd.to_datetime(df['sale_date'], dayfirst=True)
    df['weekly_sales'] = pd.to_numeric(df['weekly_sales'])
    df['temperature'] = pd.to_numeric(df['temperature'])
    df['fuel_price'] = pd.to_numeric(df['fuel_price'])
    df['cpi'] = pd.to_numeric(df['cpi'])
    df['unemployment'] = pd.to_numeric(df['unemployment'])
    print(f"Lignes transformées: {len(df)}")
    hook = PostgresHook(postgres_conn_id='training_postgres')
    hook.run("TRUNCATE public.walmart_sales")
    rows_inserted = 0
    for _, row in df.iterrows():
        hook.run("""
            INSERT INTO public.walmart_sales
            (store, sale_date, weekly_sales, holiday_flag, temperature, fuel_price, cpi, unemployment)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (store, sale_date) DO NOTHING
        """, parameters=(
            int(row['store']),
            row['sale_date'].strftime('%Y-%m-%d'),
            float(row['weekly_sales']),
            int(row['holiday_flag']),
            float(row['temperature']),
            float(row['fuel_price']),
            float(row['cpi']),
            float(row['unemployment'])
        ))
        rows_inserted += 1
    print(f"Lignes insérées: {rows_inserted}")

with DAG(
    dag_id='mini_walmart_csv_to_postgres',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
) as dag:
    t1 = PythonOperator(task_id='test_postgres_connection', python_callable=test_postgres_connection)
    t2 = PythonOperator(task_id='read_csv', python_callable=read_transform_load, retries=1)
    t1 >> t2
