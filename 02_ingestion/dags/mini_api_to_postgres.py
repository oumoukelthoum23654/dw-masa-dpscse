from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import requests

def test_postgres_connection():
    hook = PostgresHook(postgres_conn_id='training_postgres')
    hook.run("SELECT 1")
    print("Connexion PostgreSQL OK")

def extract_and_load():
    # Extract
    response = requests.get("https://dummyjson.com/users")
    data = response.json()
    users = data['users']
    print(f"Nombre de records: {len(users)}")
    
    # Transform
    rows = []
    for u in users:
        rows.append((
            u['id'],
            u['firstName'],
            u['lastName'],
            u['email'],
            u['company']['name'],
            u['address']['city']
        ))
    print(f"Lignes transformées: {len(rows)}")
    
    # Load
    hook = PostgresHook(postgres_conn_id='training_postgres')
    hook.run("TRUNCATE public.api_users")
    for row in rows:
        hook.run("""
            INSERT INTO public.api_users (id, first_name, last_name, email, company, city)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, parameters=row)
    print(f"Lignes insérées: {len(rows)}")

with DAG(
    dag_id='mini_api_to_postgres',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    t1 = PythonOperator(
        task_id='test_postgres_connection',
        python_callable=test_postgres_connection
    )
    t2 = PythonOperator(
        task_id='extract_api',
        python_callable=extract_and_load,
        retries=1
    )

    t1 >> t2
