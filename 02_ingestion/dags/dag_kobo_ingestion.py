"""
DAG: dag_kobo_ingestion
Sprint 2 - Ingestion API KoBo → Landing PostgreSQL
5 formulaires : Perte Récolte, Rendement, Sites, Exploitants, Superficies
"""
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import json
import psycopg2

# Configuration
KOBO_TOKEN = "71f5de4a017b90dc46f9b355cf48eab9e3ab4e58"
KOBO_URL   = "https://kc.kobotoolbox.org/api/v1/data"
HEADERS    = {"Authorization": f"Token {KOBO_TOKEN}"}

DB_CONN = {
    "host": "postgres", "dbname": "airflow",
    "user": "airflow", "password": "airflow"
}

FORMULAIRES = {
    1985965: "perte_recolte",
    2038064: "rendement",
    2725096: "sites_maraîchers",
    1997301: "exploitants",
    2725138: "superficies",
}

def fetch_kobo(form_id: int) -> list:
    """Récupère tous les enregistrements d'un formulaire KoBo."""
    all_data, start = [], 0
    while True:
        r = requests.get(
            f"{KOBO_URL}/{form_id}?format=json&start={start}&limit=100",
            headers=HEADERS, timeout=30
        )
        r.raise_for_status()
        batch = r.json()
        if not batch:
            break
        all_data.extend(batch)
        start += len(batch)
        if len(batch) < 100:
            break
    return all_data

def ingest_perte_recolte(**ctx):
    data = fetch_kobo(1985965)
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    inserted = updated = 0
    for r in data:
        cur.execute("""
            INSERT INTO landing.kobo_perte_recolte_raw
                (kobo_id, uuid, wilaya, moughataa, date_enquete,
                 nom_perimetre, exp_id, type_exploitant, nom_exploitant,
                 qtt_recoltee_t, qtt_perdue_av_t, qtt_perdue_pd_t,
                 causes_pertes, methode_recolte, stockage, qtt_stockee_kg,
                 contact, segments_json, submission_time, raw_json)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (kobo_id) DO UPDATE SET
                raw_json = EXCLUDED.raw_json,
                ingere_le = NOW()
        """, (
            r["_id"], r.get("_uuid"),
            r.get("Wilaya"), r.get("M_Gorgol"),
            r.get("Date_Enquete", "")[:10] or None,
            r.get("Nom_Perimetre"), r.get("EXP_ID"),
            r.get("Type_Exploitant"), r.get("Nom_Exploitant"),
            r.get("Quelle_quantit_en_tonnes_av"),
            r.get("Quelles_quantit_s_pensez_vous_"),
            r.get("Quelles_quantit_s_pensez_vous__001"),
            r.get("Quelle_sont_t_les_deux_princ"),
            r.get("Quelle_m_thode_de_r_colte_a_t"),
            r.get("Quelle_est_l_installation_de_s"),
            r.get("Quelle_quantit_de_la_r_colte_"),
            r.get("Contact_t_l_phonique_de_l_exploitant"),
            json.dumps(r.get("group_hn0sb41", []), ensure_ascii=False),
            r.get("_submission_time"),
            json.dumps(r, ensure_ascii=False)
        ))
        inserted += 1
    conn.commit()
    cur.close(); conn.close()
    print(f"✅ Perte Récolte: {inserted} enregistrements ingérés")

def ingest_generique(form_id: int, table: str, mapper_fn):
    data = fetch_kobo(form_id)
    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    for r in data:
        row = mapper_fn(r)
        cols = ", ".join(row.keys())
        vals = ", ".join(["%s"] * len(row))
        cur.execute(f"""
            INSERT INTO landing.{table} ({cols})
            VALUES ({vals})
            ON CONFLICT (kobo_id) DO UPDATE SET
                raw_json = EXCLUDED.raw_json,
                ingere_le = NOW()
        """, list(row.values()))
    conn.commit()
    cur.close(); conn.close()
    print(f"✅ {table}: {len(data)} enregistrements ingérés")

def ingest_rendement(**ctx):
    def mapper(r):
        geo = r.get("group_ly6cf57", [{}])
        return {
            "kobo_id": r["_id"], "uuid": r.get("_uuid"),
            "wilaya": r.get("wilaya"), "moughataa": r.get("mougataa"),
            "commune": r.get("commune"), "zone": r.get("Zone"),
            "date_collecte": (r.get("Date_collecte") or "")[:10] or None,
            "enqueteur": r.get("Nom_enqu_teur"),
            "coord_y": r.get("Coord_Y"),
            "segments_json": json.dumps(geo, ensure_ascii=False),
            "submission_time": r.get("_submission_time"),
            "raw_json": json.dumps(r, ensure_ascii=False)
        }
    ingest_generique(2038064, "kobo_rendement_raw", mapper)

def ingest_sites(**ctx):
    def mapper(r):
        return {
            "kobo_id": r["_id"], "uuid": r.get("_uuid"),
            "wilaya": r.get("wilaya"), "moughataa": r.get("mougataa"),
            "commune": r.get("commune"),
            "campagne": r.get("Campagne_Agricole"),
            "saison": r.get("Saison"),
            "date_remplissage": (r.get("Date_de_remplissage") or "")[:10] or None,
            "nom_site": r.get("Nom_du_site"),
            "coord_gps": r.get("Coordonn_es_GPS"),
            "superficie_ha": r.get("Superficie_exploit_e_du_site_en_Ha"),
            "source_eau": r.get("Source_d_eau"),
            "nb_motopompes": r.get("Nombre_motopompes"),
            "raw_json": json.dumps(r, ensure_ascii=False)
        }
    ingest_generique(2725096, "kobo_sites_maraîchers_raw", mapper)

def ingest_exploitants(**ctx):
    def mapper(r):
        return {
            "kobo_id": r["_id"], "uuid": r.get("_uuid"),
            "wilaya": r.get("wilaya"), "moughataa": r.get("mougataa"),
            "commune": r.get("commune"),
            "campagne": r.get("Campagne_agricole"),
            "date_remplissage": (r.get("Date_de_remplissage") or "")[:10] or None,
            "type_exploitation": r.get("Type_d_exploitation"),
            "sexe": r.get("Sexe_de_l_exploitant"),
            "niveau_instruction": r.get("Niveau_d_instruction"),
            "statut_foncier": r.get("Statut_d_occupation_de_la_terr"),
            "source_eau": r.get("Principale_source_d_eau_utilis"),
            "type_irrigation": r.get("Type_d_irrigation"),
            "raw_json": json.dumps(r, ensure_ascii=False)
        }
    ingest_generique(1997301, "kobo_exploitants_raw", mapper)

def ingest_superficies(**ctx):
    def mapper(r):
        return {
            "kobo_id": r["_id"], "uuid": r.get("_uuid"),
            "wilaya": r.get("wilaya"), "moughataa": r.get("mougataa"),
            "commune": r.get("commune"),
            "campagne": r.get("Campagne_agricole"),
            "saison": r.get("Saison"),
            "date_remplissage": (r.get("Date_de_remplissage") or "")[:10] or None,
            "coord_gps": r.get("Coordonn_es_GPS"),
            "lieu_vente": r.get("Nom_du_lieu_de_vente"),
            "distance_km": r.get("Distance_du_lieu_de_de_production_en_km"),
            "types_acheteurs": r.get("Types_d_acheteurs"),
            "raw_json": json.dumps(r, ensure_ascii=False)
        }
    ingest_generique(2725138, "kobo_superficies_raw", mapper)

# DAG
default_args = {
    "owner": "dpscse",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dag_kobo_ingestion",
    default_args=default_args,
    description="Ingestion API KoBo → Landing PostgreSQL",
    schedule="0 6 * * *",
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["sprint2", "kobo", "landing"],
) as dag:

    t1 = PythonOperator(task_id="ingest_perte_recolte",  python_callable=ingest_perte_recolte)
    t2 = PythonOperator(task_id="ingest_rendement",      python_callable=ingest_rendement)
    t3 = PythonOperator(task_id="ingest_sites",          python_callable=ingest_sites)
    t4 = PythonOperator(task_id="ingest_exploitants",    python_callable=ingest_exploitants)
    t5 = PythonOperator(task_id="ingest_superficies",    python_callable=ingest_superficies)

    t1 >> t2 >> t3 >> t4 >> t5
