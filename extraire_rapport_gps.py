"""
SCRIPT : Extraction du Rapport Final GPS
MASA / DPSCSE --- Equipe Data Engineering

UTILISATION :
    1. Assure-toi que Docker est lance :
       cd ~/airflow-docker && docker compose up -d

    2. Lance ce script depuis WSL :
       python3 extraire_rapport_gps.py

    3. Le rapport sera affiche dans le terminal
       et exporte dans : rapport_gps_final.csv
"""

import psycopg2
import csv
from datetime import datetime

# ─────────────────────────────────────────
# CONNEXION POSTGRESQL
# ─────────────────────────────────────────
DB = {
    'host':     'localhost',
    'port':     5432,
    'dbname':   'airflow',
    'user':     'airflow',
    'password': 'airflow'
}

# ─────────────────────────────────────────
# TABLES DES 4 DATASETS
# ─────────────────────────────────────────
TABLES = {
    'Cultures Dieri':  'cultures_dieri',
    'RDT Dieri':       'rdt_dieri',
    'Perimetres':      'perimetres_maraîchers',
    'Rendement SN':    'rendement_sn',
}

# ─────────────────────────────────────────
# EXTRACTION
# ─────────────────────────────────────────
def extraire_rapport():

    # Connexion
    try:
        conn = psycopg2.connect(**DB)
        cur  = conn.cursor()
        print("✅ Connexion PostgreSQL OK\n")
    except Exception as e:
        print(f"❌ Connexion impossible : {e}")
        print("   → Lance Docker : cd ~/airflow-docker && docker compose up -d")
        return

    rapport_csv = []
    total_ok = total_corrige = total_quarantaine = total_general = 0

    print("=" * 65)
    print("   RAPPORT FINAL GPS --- MASA / DPSCSE")
    print(f"   Genere le : {datetime.now().strftime('%d/%m/%Y a %H:%M')}")
    print("=" * 65)

    for nom, table in TABLES.items():
        try:
            # Statistiques par statut GPS
            cur.execute(
                f'SELECT gps_statut, COUNT(*) FROM "{table}" '
                f'GROUP BY gps_statut ORDER BY gps_statut'
            )
            rows  = cur.fetchall()
            stats = {r[0]: r[1] for r in rows}

            ok          = stats.get('ok', 0)
            corrige     = stats.get('corrige', 0)
            quarantaine = stats.get('quarantaine', 0)
            total       = ok + corrige + quarantaine

            total_ok          += ok
            total_corrige     += corrige
            total_quarantaine += quarantaine
            total_general     += total

            pct_ok   = round(ok / total * 100, 1) if total > 0 else 0
            pct_corr = round(corrige / total * 100, 1) if total > 0 else 0
            pct_quar = round(quarantaine / total * 100, 1) if total > 0 else 0

            print(f"\n  Dataset : {nom}")
            print(f"  Table   : {table}")
            print(f"  {'─' * 50}")
            print(f"  Total enregistrements  : {total}")
            print(f"  ✅ OK          : {ok:>5}  ({pct_ok}%)")
            print(f"  🔧 Corriges    : {corrige:>5}  ({pct_corr}%)")
            print(f"  ⚠️  Quarantaine : {quarantaine:>5}  ({pct_quar}%)")

            # Sources de correction
            cur.execute(
                f'SELECT gps_source, COUNT(*) FROM "{table}" '
                f"WHERE gps_statut='corrige' "
                f'GROUP BY gps_source ORDER BY COUNT(*) DESC'
            )
            sources_corr = cur.fetchall()
            if sources_corr:
                print(f"  Sources de correction :")
                for src, cnt in sources_corr:
                    print(f"    → {src} : {cnt} enregistrements")

            # Causes quarantaine
            cur.execute(
                f'SELECT gps_source, COUNT(*) FROM "{table}" '
                f"WHERE gps_statut='quarantaine' "
                f'GROUP BY gps_source ORDER BY COUNT(*) DESC'
            )
            sources_quar = cur.fetchall()
            if sources_quar:
                print(f"  Causes quarantaine :")
                for src, cnt in sources_quar:
                    print(f"    → {src} : {cnt} enregistrements")

            rapport_csv.append({
                'Dataset':      nom,
                'Table':        table,
                'Total':        total,
                'OK':           ok,
                'Corriges':     corrige,
                'Quarantaine':  quarantaine,
                'Pct_OK':       pct_ok,
                'Pct_Corriges': pct_corr,
                'Pct_Quarantaine': pct_quar
            })

        except Exception as e:
            print(f"\n  ❌ Erreur sur la table {table} : {e}")

    # ── TOTAL GENERAL ──────────────────────────────────────
    pct_ok_g   = round(total_ok / total_general * 100, 1) if total_general > 0 else 0
    pct_corr_g = round(total_corrige / total_general * 100, 1) if total_general > 0 else 0
    pct_quar_g = round(total_quarantaine / total_general * 100, 1) if total_general > 0 else 0

    print(f"\n{'=' * 65}")
    print(f"   TOTAL GENERAL --- 4 DATASETS")
    print(f"  {'─' * 50}")
    print(f"  Total enregistrements  : {total_general}")
    print(f"  ✅ OK          : {total_ok:>5}  ({pct_ok_g}%)")
    print(f"  🔧 Corriges    : {total_corrige:>5}  ({pct_corr_g}%)")
    print(f"  ⚠️  Quarantaine : {total_quarantaine:>5}  ({pct_quar_g}%)")
    print(f"{'=' * 65}")

    # ── EXPORT CSV ─────────────────────────────────────────
    output_file = 'rapport_gps_final.csv'
    with open(output_file, 'w', newline='', encoding='utf-8') as f:
        champs = ['Dataset','Table','Total','OK','Corriges','Quarantaine',
                  'Pct_OK','Pct_Corriges','Pct_Quarantaine']
        writer = csv.DictWriter(f, fieldnames=champs)
        writer.writeheader()
        for r in rapport_csv:
            writer.writerow(r)
        writer.writerow({
            'Dataset': 'TOTAL', 'Table': '-',
            'Total': total_general,
            'OK': total_ok, 'Corriges': total_corrige, 'Quarantaine': total_quarantaine,
            'Pct_OK': pct_ok_g, 'Pct_Corriges': pct_corr_g, 'Pct_Quarantaine': pct_quar_g
        })

    print(f"\n  ✅ Rapport CSV exporte : {output_file}")

    cur.close()
    conn.close()


if __name__ == '__main__':
    extraire_rapport()
