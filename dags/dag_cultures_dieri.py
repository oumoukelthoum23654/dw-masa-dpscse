"""
DAG : cultures_dieri_gps_pipeline
Connexion directe PostgreSQL via psycopg2 (pas de DNS)
"""

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import numpy as np
import psycopg2
import math

# ============================================================
# CONFIGURATION — Connexion directe par IP
# ============================================================
DB = dict(host='postgres', dbname='airflow', user='airflow', password='airflow', port=5432)
FICHIER_CSV = '/opt/airflow/data/incoming/Questionnaire Cultures Pluviales DIERI P.csv'
COL_X, COL_Y = 'Coord_X_village', 'Coord_Y_village'
COL_WILAYA, COL_VILLAGE = 'Code_wilaya', 'Nom_village'
TABLE_PG = 'public.cultures_dieri'

# ============================================================
# FONCTIONS GPS
# ============================================================
def utm_to_wgs84(easting, northing, zone=28):
    try:
        a=6378137.0; f=1/298.257223563; b=a*(1-f)
        e2=1-(b/a)**2; k0=0.9996
        x=easting-500000.0; y=float(northing)
        M=y/k0; mu=M/(a*(1-e2/4-3*e2**2/64-5*e2**3/256))
        e1=(1-math.sqrt(1-e2))/(1+math.sqrt(1-e2))
        phi1=(mu+(3*e1/2-27*e1**3/32)*math.sin(2*mu)
              +(21*e1**2/16-55*e1**4/32)*math.sin(4*mu)
              +(151*e1**3/96)*math.sin(6*mu))
        N1=a/math.sqrt(1-e2*math.sin(phi1)**2)
        T1=math.tan(phi1)**2
        R1=a*(1-e2)/(1-e2*math.sin(phi1)**2)**1.5
        D=x/(N1*k0)
        lat=phi1-(N1*math.tan(phi1)/R1)*(D**2/2-(5+3*T1)*D**4/24)
        lat=math.degrees(lat)
        lon0=(zone-1)*6-180+3
        lon=(D-(1+2*T1)*D**3/6)/math.cos(phi1)
        lon=lon0+math.degrees(lon)
        return round(lat,6), round(lon,6)
    except:
        return None, None

def normaliser_wilaya(code):
    if pd.isna(code): return ''
    return str(code).strip().replace('O','0').replace('o','0')

def detecter_zone(wilaya):
    w=str(wilaya).lower()
    if any(z in w for z in ['hodh','gorgol','guidimaka','assaba']): return 29
    return 28

def chercher_village(df, idx):
    village=df.loc[idx, COL_VILLAGE]
    if pd.isna(village): return None, None, None
    mask=(df[COL_VILLAGE]==village)&df[COL_X].notna()&df[COL_Y].notna()&(df.index!=idx)
    for _, row in df[mask].iterrows():
        xi=pd.to_numeric(row[COL_X], errors='coerce')
        yi=pd.to_numeric(row[COL_Y], errors='coerce')
        if 100_000<=xi<=950_000 and 1_000_000<=yi<=2_500_000:
            return xi, yi, 'copie_meme_village'
    return None, None, None

# ============================================================
# TÂCHES
# ============================================================
def test_connexion():
    conn = psycopg2.connect(**DB)
    conn.close()
    print("✅ Connexion PostgreSQL OK")

def lire_fichier(**context):
    df = pd.read_csv(FICHIER_CSV, low_memory=False)
    print(f"✅ Fichier lu : {len(df)} lignes")
    context['ti'].xcom_push(key='nb_lignes', value=len(df))

def detecter_problemes(**context):
    df = pd.read_csv(FICHIER_CSV, low_memory=False)
    x = pd.to_numeric(df[COL_X], errors='coerce')
    y = pd.to_numeric(df[COL_Y], errors='coerce')
    print(f"📊 Détection Cultures Dieri ({len(df)} lignes) :")
    print(f"   P2 inversés    : {int((x>1_500_000).sum())}")
    print(f"   P3a >10M       : {int(((x>10_000_000)|(y>10_000_000)).sum())}")
    print(f"   P3b hors plage : {int(((x>0)&(x<100_000)).sum())}")
    print(f"   P3c zéros      : {int(((x==0)|(y==0)).sum())}")
    print(f"   P4 manquants   : {int((x.isna()|y.isna()).sum())}")

def corriger_et_charger(**context):
    conn = psycopg2.connect(**DB)
    cur = conn.cursor()

    cur.execute(f"TRUNCATE {TABLE_PG}")
    conn.commit()

    df = pd.read_csv(FICHIER_CSV, low_memory=False)
    df['wilaya_norm'] = df[COL_WILAYA].apply(normaliser_wilaya)
    compteurs = {'ok':0,'corrige':0,'quarantaine':0}

    for idx in df.index:
        xi = pd.to_numeric(df.loc[idx, COL_X], errors='coerce')
        yi = pd.to_numeric(df.loc[idx, COL_Y], errors='coerce')
        wilaya = df.loc[idx,'wilaya_norm']
        zone = detecter_zone(wilaya)
        village = str(df.loc[idx, COL_VILLAGE])
        code_w = str(df.loc[idx, COL_WILAYA])
        x_orig, y_orig = xi, yi
        statut, source, lat, lon = 'ok','original',None,None

        if pd.isna(xi) or pd.isna(yi):
            x_cop,y_cop,src = chercher_village(df, idx)
            if x_cop:
                xi,yi,statut,source = x_cop,y_cop,'corrige',src
                lat,lon = utm_to_wgs84(xi,yi,zone)
                compteurs['corrige']+=1
            else:
                statut,source='quarantaine','gps_absent_introuvable'
                compteurs['quarantaine']+=1
        elif xi==0 or yi==0:
            statut,source='quarantaine','coordonnee_zero'
            compteurs['quarantaine']+=1
        elif xi>10_000_000 or yi>10_000_000:
            if yi>10_000_000:
                yi_t=float(str(int(yi))[1:])
                if 1_000_000<=yi_t<=2_500_000:
                    yi=yi_t; statut,source='corrige','correction_10M'
                    lat,lon=utm_to_wgs84(xi,yi,zone); compteurs['corrige']+=1
                else:
                    statut,source='quarantaine','valeur_10M_non_corrigeable'; compteurs['quarantaine']+=1
            else:
                statut,source='quarantaine','valeur_10M_non_corrigeable'; compteurs['quarantaine']+=1
        elif xi>1_500_000 and 100_000<=yi<=950_000:
            xi,yi=yi,xi; statut,source='corrige','xy_inverse_corrige'
            lat,lon=utm_to_wgs84(xi,yi,zone); compteurs['corrige']+=1
        elif xi>1_500_000:
            statut,source='quarantaine','xy_inverse_complexe'; compteurs['quarantaine']+=1
        elif xi<100_000:
            statut,source='quarantaine','coordonnee_hors_plage'; compteurs['quarantaine']+=1
        else:
            lat,lon=utm_to_wgs84(xi,yi,zone); compteurs['ok']+=1

        cur.execute(f"""
            INSERT INTO {TABLE_PG}
            (nom_village,code_wilaya,wilaya_norm,coord_x_original,coord_y_original,
             coord_x,coord_y,latitude,longitude,gps_statut,gps_source)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, (village, code_w, str(wilaya),
              float(x_orig) if pd.notna(x_orig) else None,
              float(y_orig) if pd.notna(y_orig) else None,
              float(xi) if pd.notna(xi) else None,
              float(yi) if pd.notna(yi) else None,
              lat, lon, statut, source))

    conn.commit()
    cur.close()
    conn.close()
    print(f"✅ Cultures Dieri chargé :")
    print(f"   OK          : {compteurs['ok']}")
    print(f"   Corrigés    : {compteurs['corrige']}")
    print(f"   Quarantaine : {compteurs['quarantaine']}")

def rapport_final(**context):
    conn = psycopg2.connect(**DB)
    cur = conn.cursor()
    cur.execute(f"SELECT gps_statut, COUNT(*) FROM {TABLE_PG} GROUP BY gps_statut")
    rows = cur.fetchall()
    cur.close(); conn.close()
    print(f"\n📊 RAPPORT FINAL - Cultures Dieri :")
    for row in rows:
        print(f"   {row[0]} : {row[1]} lignes")

# ============================================================
# DAG
# ============================================================
with DAG(
    dag_id='cultures_dieri_gps_pipeline',
    start_date=datetime(2024,1,1),
    schedule=None, catchup=False,
    description='Correction GPS Cultures Dieri → PostgreSQL',
    tags=['gps','kobo','mauritanie'],
) as dag:
    t1 = PythonOperator(task_id='test_connexion',     python_callable=test_connexion)
    t2 = PythonOperator(task_id='lire_fichier',        python_callable=lire_fichier)
    t3 = PythonOperator(task_id='detecter_problemes',  python_callable=detecter_problemes)
    t4 = PythonOperator(task_id='corriger_et_charger', python_callable=corriger_et_charger)
    t5 = PythonOperator(task_id='rapport_final',       python_callable=rapport_final)
    t1 >> t2 >> t3 >> t4 >> t5
