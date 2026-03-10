"""
DAG: dag_kobo_staging
Sprint 2 - Transformation Landing → Staging
Nettoyage et normalisation des données KoBo
"""
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import psycopg2

DB_CONN = {
    "host": "postgres", "dbname": "airflow",
    "user": "airflow", "password": "airflow"
}

def transform_perte_recolte(**ctx):
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO staging.perte_recolte
            (id, wilaya, moughataa, date_enquete, nom_perimetre, exp_id,
             type_exploitant, nom_exploitant, qtt_recoltee_t, qtt_perdue_av_t,
             qtt_perdue_pd_t, causes_pertes, methode_recolte)
        SELECT
            kobo_id,
            LOWER(TRIM(wilaya)),
            LOWER(TRIM(moughataa)),
            date_enquete,
            TRIM(nom_perimetre),
            UPPER(TRIM(exp_id)),
            LOWER(TRIM(type_exploitant)),
            TRIM(nom_exploitant),
            COALESCE(qtt_recoltee_t, 0),
            COALESCE(qtt_perdue_av_t, 0),
            COALESCE(qtt_perdue_pd_t, 0),
            causes_pertes,
            methode_recolte
        FROM landing.kobo_perte_recolte_raw
        ON CONFLICT (id) DO UPDATE SET
            wilaya = EXCLUDED.wilaya,
            charge_le = NOW()
    """)
    n = cur.rowcount
    conn.commit(); cur.close(); conn.close()
    print(f"✅ staging.perte_recolte: {n} lignes chargées")

def transform_rendement(**ctx):
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO staging.rendement
            (id, wilaya, moughataa, commune, zone, date_collecte, coord_y)
        SELECT
            kobo_id,
            LOWER(TRIM(wilaya)),
            LOWER(TRIM(moughataa)),
            LOWER(TRIM(commune)),
            TRIM(zone),
            date_collecte,
            coord_y
        FROM landing.kobo_rendement_raw
        ON CONFLICT (id) DO UPDATE SET
            wilaya = EXCLUDED.wilaya,
            charge_le = NOW()
    """)
    n = cur.rowcount
    conn.commit(); cur.close(); conn.close()
    print(f"✅ staging.rendement: {n} lignes chargées")

def transform_sites(**ctx):
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO staging.sites_maraîchers
            (id, wilaya, moughataa, commune, campagne, saison,
             nom_site, superficie_ha, source_eau, nb_motopompes)
        SELECT
            kobo_id,
            LOWER(TRIM(wilaya)),
            LOWER(TRIM(moughataa)),
            LOWER(TRIM(commune)),
            campagne, saison,
            TRIM(nom_site),
            superficie_ha,
            source_eau,
            nb_motopompes
        FROM landing.\"kobo_sites_maraîchers_raw\"
        ON CONFLICT (id) DO UPDATE SET
            wilaya = EXCLUDED.wilaya,
            charge_le = NOW()
    """)
    n = cur.rowcount
    conn.commit(); cur.close(); conn.close()
    print(f"✅ staging.sites_maraîchers: {n} lignes chargées")

def transform_exploitants(**ctx):
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO staging.exploitants
            (id, wilaya, moughataa, commune, campagne, type_exploitation,
             sexe, niveau_instruction, statut_foncier, source_eau, type_irrigation)
        SELECT
            kobo_id,
            LOWER(TRIM(wilaya)),
            LOWER(TRIM(moughataa)),
            LOWER(TRIM(commune)),
            campagne,
            type_exploitation,
            LOWER(TRIM(sexe)),
            niveau_instruction,
            statut_foncier,
            source_eau,
            type_irrigation
        FROM landing.kobo_exploitants_raw
        ON CONFLICT (id) DO UPDATE SET
            wilaya = EXCLUDED.wilaya,
            charge_le = NOW()
    """)
    n = cur.rowcount
    conn.commit(); cur.close(); conn.close()
    print(f"✅ staging.exploitants: {n} lignes chargées")

def transform_superficies(**ctx):
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO staging.superficies
            (id, wilaya, moughataa, commune, campagne, saison,
             lieu_vente, distance_km, types_acheteurs)
        SELECT
            kobo_id,
            LOWER(TRIM(wilaya)),
            LOWER(TRIM(moughataa)),
            LOWER(TRIM(commune)),
            campagne, saison,
            lieu_vente,
            distance_km,
            types_acheteurs
        FROM landing.kobo_superficies_raw
        ON CONFLICT (id) DO UPDATE SET
            wilaya = EXCLUDED.wilaya,
            charge_le = NOW()
    """)
    n = cur.rowcount
    conn.commit(); cur.close(); conn.close()
    print(f"✅ staging.superficies: {n} lignes chargées")

default_args = {
    "owner": "dpscse",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dag_kobo_staging",
    default_args=default_args,
    description="Transformation Landing → Staging KoBo",
    schedule="0 7 * * *",
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["sprint2", "kobo", "staging"],
) as dag:

    t1 = PythonOperator(task_id="transform_perte_recolte",  python_callable=transform_perte_recolte)
    t2 = PythonOperator(task_id="transform_rendement",      python_callable=transform_rendement)
    t3 = PythonOperator(task_id="transform_sites",          python_callable=transform_sites)
    t4 = PythonOperator(task_id="transform_exploitants",    python_callable=transform_exploitants)
    t5 = PythonOperator(task_id="transform_superficies",    python_callable=transform_superficies)

    t1 >> t2 >> t3 >> t4 >> t5
