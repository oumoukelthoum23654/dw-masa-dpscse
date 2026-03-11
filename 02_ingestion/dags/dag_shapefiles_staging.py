"""
DAG: dag_shapefiles_staging
Sprint 2 - Transformation Landing → Staging Shapefiles
"""
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import psycopg2

DB_CONN = {"host": "postgres", "dbname": "airflow", "user": "airflow", "password": "airflow"}

def transform_trz_csc2023(**ctx):
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO staging.trz_csc2023
            (id, num_d, num, nom, moughataa, zone, sup_ha, coord_x, coord_y, contact)
        SELECT
            id,
            NULLIF(TRIM(num_d),'')::INTEGER,
            NULLIF(TRIM(num),'')::INTEGER,
            INITCAP(TRIM(nom)),
            UPPER(TRIM(moughataa)),
            LOWER(TRIM(zone)),
            NULLIF(TRIM(sup_ha),'')::NUMERIC,
            NULLIF(TRIM(coord_x),'')::NUMERIC,
            NULLIF(TRIM(coord_y),'')::NUMERIC,
            TRIM(contact)
        FROM landing.trz_csc2023_raw
        ON CONFLICT (id) DO UPDATE SET
            nom = EXCLUDED.nom, charge_le = NOW()
    """)
    n = cur.rowcount
    conn.commit(); cur.close(); conn.close()
    print(f"✅ staging.trz_csc2023 : {n} lignes chargées")

def transform_trz_sn2024(**ctx):
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO staging.trz_sn2024
            (id, num_d, nom_exploitant, moughataa, zone, sup_ha,
             etat_affectation, statut_af, coord_x, coord_y, contact, enclave)
        SELECT
            id,
            NULLIF(TRIM(num_d),'')::INTEGER,
            INITCAP(TRIM(nom_exploitant)),
            UPPER(TRIM(moughataa)),
            LOWER(TRIM(zone)),
            NULLIF(TRIM(sup_ha),'')::NUMERIC,
            UPPER(TRIM(etat_affectation)),
            statut_af,
            NULLIF(TRIM(coord_x),'')::NUMERIC,
            NULLIF(TRIM(coord_y),'')::NUMERIC,
            TRIM(contact),
            CASE WHEN TRIM(enclave) = '1' THEN TRUE ELSE FALSE END
        FROM landing.trz_sn2024_raw
        ON CONFLICT (id) DO UPDATE SET
            nom_exploitant = EXCLUDED.nom_exploitant, charge_le = NOW()
    """)
    n = cur.rowcount
    conn.commit(); cur.close(); conn.close()
    print(f"✅ staging.trz_sn2024 : {n} lignes chargées")

def transform_maraichage_2022(**ctx):
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO staging.maraichage_2022
            (id, wilaya, moughataa, commune, zone, localite,
             code_exploit, nom_exploitant, coord_x, coord_y, superficie_ha)
        SELECT
            id,
            UPPER(TRIM(wilaya)),
            UPPER(TRIM(moughataa)),
            UPPER(TRIM(commune)),
            LOWER(TRIM(zone)),
            INITCAP(TRIM(localite)),
            TRIM(code_exploit),
            INITCAP(TRIM(nom_exploitant)),
            NULLIF(REPLACE(TRIM(coord_x),',','.'),'')::NUMERIC,
            NULLIF(REPLACE(TRIM(coord_y),',','.'),'')::NUMERIC,
            NULLIF(REPLACE(TRIM(superficie_ha),',','.'),'')::NUMERIC
        FROM landing.maraichage_2022_raw
        ON CONFLICT (id) DO UPDATE SET
            nom_exploitant = EXCLUDED.nom_exploitant, charge_le = NOW()
    """)
    n = cur.rowcount
    conn.commit(); cur.close(); conn.close()
    print(f"✅ staging.maraichage_2022 : {n} lignes chargées")

default_args = {"owner": "dpscse", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="dag_shapefiles_staging", default_args=default_args,
         description="Transformation Landing → Staging Shapefiles MASA",
         schedule=None, start_date=datetime(2026, 3, 1), catchup=False,
         tags=["sprint2","shapefile","staging"]) as dag:

    t1 = PythonOperator(task_id="transform_trz_csc2023",    python_callable=transform_trz_csc2023)
    t2 = PythonOperator(task_id="transform_trz_sn2024",     python_callable=transform_trz_sn2024)
    t3 = PythonOperator(task_id="transform_maraichage_2022",python_callable=transform_maraichage_2022)

    t1 >> t2 >> t3
