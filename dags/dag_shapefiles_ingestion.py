"""
DAG: dag_shapefiles_ingestion
Sprint 2 - Ingestion Shapefiles MASA → Landing PostgreSQL
Sources : TRZ_CSC-2023, TRZ_SN-24, Maraichage_2022
"""
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import psycopg2
import json
import struct
import csv
import os
import zipfile

DB_CONN = {
    "host": "postgres", "dbname": "airflow",
    "user": "airflow", "password": "airflow"
}

DATA_DIR = "/opt/airflow/data/incoming"

# ─── UTILITAIRE : Lire un fichier DBF ───
def read_dbf(filepath, encoding='utf-8'):
    with open(filepath, 'rb') as f:
        f.read(4)
        num_records = struct.unpack('<I', f.read(4))[0]
        header_size = struct.unpack('<H', f.read(2))[0]
        record_size = struct.unpack('<H', f.read(2))[0]
        f.seek(32)

        fields = []
        while True:
            field_data = f.read(32)
            if field_data[0] == 0x0D:
                break
            name = field_data[:11].replace(b'\x00', b'').decode('ascii', errors='ignore')
            ftype = chr(field_data[11])
            length = field_data[16]
            fields.append((name, ftype, length))

        f.seek(header_size)
        records = []
        for _ in range(num_records):
            flag = f.read(1)
            if flag == b'*':
                f.read(record_size - 1)
                continue
            row = {}
            for name, ftype, length in fields:
                val = f.read(length).decode(encoding, errors='ignore').strip()
                row[name] = val
            records.append(row)

    return records


# ─── TASK 1 : Ingestion TRZ CSC 2023 ───
def ingest_trz_csc2023(**ctx):
    zip_path = os.path.join(DATA_DIR, "CSC23_TRZ.zip")

    # Extraire le ZIP
    extract_dir = "/tmp/csc2023"
    os.makedirs(extract_dir, exist_ok=True)
    with zipfile.ZipFile(zip_path, 'r') as z:
        z.extractall(extract_dir)

    dbf_path = os.path.join(extract_dir, "CSC23_TRZ", "TRZ_CSC-2023_VF.dbf")
    records = read_dbf(dbf_path, encoding='utf-8')

    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()

    count = 0
    for r in records:
        cur.execute("""
            INSERT INTO landing.trz_csc2023_raw
                (num_d, num, nom, moughataa, zone, sup_ha,
                 coord_x, coord_y, contact, obs, nom_0101, raw_json)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            r.get('Num_D'), r.get('Num'), r.get('Nom'),
            r.get('MOUGH'), r.get('Zone'), r.get('SUP'),
            r.get('X'), r.get('Y'), r.get('Contact'),
            r.get('OBS'), r.get('NOM_0101'),
            json.dumps(r)
        ))
        count += 1

    conn.commit()
    cur.close()
    conn.close()
    print(f"✅ landing.trz_csc2023_raw : {count} enregistrements ingérés")


# ─── TASK 2 : Ingestion TRZ SN 2024 ───
def ingest_trz_sn2024(**ctx):
    zip_path = os.path.join(DATA_DIR, "TRZ_SN-24_VF.zip")

    extract_dir = "/tmp/sn2024"
    os.makedirs(extract_dir, exist_ok=True)
    with zipfile.ZipFile(zip_path, 'r') as z:
        z.extractall(extract_dir)

    base = os.path.join(extract_dir, "TRZ SN-24_VF")

    sources = [
        ("TRZ_SN-24_NON_AF.dbf",     "NON_AF"),
        ("TRZ_SN-24_PARTIEL_AF.dbf", "PARTIEL_AF"),
        ("TRZ_SN-24_TOTAL_AF.dbf",   "TOTAL_AF"),
    ]

    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    total = 0

    for dbf_file, statut in sources:
        dbf_path = os.path.join(base, dbf_file)
        records = read_dbf(dbf_path, encoding='utf-8')

        for r in records:
            # Normaliser les noms de colonnes selon le fichier
            nom = r.get('Nom_Exp') or r.get('Nom_Exploi') or ''
            mough = r.get('Moughat') or r.get('MOUGH') or ''
            zone = r.get('Zone_1') or r.get('Zone') or ''

            cur.execute("""
                INSERT INTO landing.trz_sn2024_raw
                    (num_d, nom_exploitant, moughataa, zone, sup_ha,
                     etat_affectation, statut_af, coord_x, coord_y,
                     contact, enclave, source_fichier, raw_json)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                r.get('Num_D'), nom, mough, zone, r.get('SUP'),
                r.get('ETAT'), statut,
                r.get('X'), r.get('Y'),
                r.get('contact'), r.get('ENCLAV', ''),
                dbf_file, json.dumps(r)
            ))
            total += 1

    conn.commit()
    cur.close()
    conn.close()
    print(f"✅ landing.trz_sn2024_raw : {total} enregistrements ingérés (NON_AF + PARTIEL + TOTAL)")


# ─── TASK 3 : Ingestion Maraîchage 2022 ───
def ingest_maraichage_2022(**ctx):
    zip_path = os.path.join(DATA_DIR, "MMARAICHAGE_2022.zip")

    extract_dir = "/tmp/maraichage2022"
    os.makedirs(extract_dir, exist_ok=True)
    with zipfile.ZipFile(zip_path, 'r') as z:
        z.extractall(extract_dir)

    csv_path = os.path.join(extract_dir, "MMARAICHAGE 2022", "Maraichage_2022.csv")

    conn = psycopg2.connect(**DB_CONN)
    cur = conn.cursor()
    count = 0

    with open(csv_path, encoding='latin-1') as f:
        reader = csv.DictReader(f, delimiter=',')
        for r in reader:
            cur.execute("""
                INSERT INTO landing.maraichage_2022_raw
                    (wilaya, cod_wil, moughataa, cod_mough, commune,
                     cod_commune, zone, localite, code_exploit,
                     nom_exploitant, coord_x, coord_y, superficie_ha, raw_json)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, (
                r.get('WILAYA'), r.get('COD_WIL'),
                r.get('MOUGH'), r.get('MOUGH2'),
                r.get('COMMUNE'), r.get('COD_C0MMUNE2'),
                r.get('ZONE'), r.get('LOCALITE'),
                r.get('CODE_EXPLOIT'), r.get('NOM EXPLOITANT'),
                r.get('X'), r.get('Y'),
                r.get('SUPERFICIE_TOTAL'),
                json.dumps(dict(r))
            ))
            count += 1

    conn.commit()
    cur.close()
    conn.close()
    print(f"✅ landing.maraichage_2022_raw : {count} enregistrements ingérés")


# ─── DAG ───
default_args = {
    "owner": "dpscse",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dag_shapefiles_ingestion",
    default_args=default_args,
    description="Ingestion Shapefiles MASA → Landing (CSC2023, SN2024, Maraîchage2022)",
    schedule=None,  # Manuel uniquement — données historiques
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["sprint2", "shapefile", "landing", "historique"],
) as dag:

    t1 = PythonOperator(
        task_id="ingest_trz_csc2023",
        python_callable=ingest_trz_csc2023
    )
    t2 = PythonOperator(
        task_id="ingest_trz_sn2024",
        python_callable=ingest_trz_sn2024
    )
    t3 = PythonOperator(
        task_id="ingest_maraichage_2022",
        python_callable=ingest_maraichage_2022
    )

    t1 >> t2 >> t3
