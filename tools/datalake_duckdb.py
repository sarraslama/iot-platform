#!/usr/bin/env python3
"""
Bonus : exposition et compaction du data lake Parquet avec DuckDB.

Le DAG écrit un fichier par jour : data-lake/consolidations/date=YYYY-MM-DD/consolidation_YYYY-MM-DD.parquet
DuckDB lit toute l'arborescence d'un coup (partitionnement Hive => colonne `date`).

    # depuis le conteneur Airflow (duckdb y est installé, le data lake y est monté)
    docker compose exec service-airflow python /opt/airflow/tools/datalake_duckdb.py
    docker compose exec service-airflow python /opt/airflow/tools/datalake_duckdb.py --compacter 2026-11
    docker compose exec service-airflow python /opt/airflow/tools/datalake_duckdb.py --sql "SELECT ..."
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

import duckdb

LAKE = Path(os.getenv("DATA_LAKE_DIR", "/opt/airflow/data-lake"))
GLOB = str(LAKE / "consolidations" / "*" / "*.parquet")

REQUETES = {
    "Volume et alertes par jour": """
        SELECT date, sum(nb_mesures) AS mesures, sum(nb_alertes) AS alertes,
               round(1000.0 * sum(nb_alertes) / sum(nb_mesures), 3) AS alertes_pour_mille
        FROM hist GROUP BY date ORDER BY date""",
    "Capteurs les plus instables (écart-type moyen, par type)": """
        SELECT type, capteur_id, round(avg(ecart_type), 3) AS ecart_type_moyen, sum(nb_alertes) AS alertes
        FROM hist GROUP BY type, capteur_id
        QUALIFY row_number() OVER (PARTITION BY type ORDER BY avg(ecart_type) DESC) <= 3
        ORDER BY type, ecart_type_moyen DESC""",
    "Moyenne pondérée sur tout l'historique (pondération par nb_mesures)": """
        SELECT type, round(sum(moyenne * nb_mesures) / sum(nb_mesures), 3) AS moyenne_ponderee,
               min(minimum) AS min_absolu, max(maximum) AS max_absolu, count(DISTINCT date) AS jours
        FROM hist GROUP BY type ORDER BY type""",
}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--sql", help="requête libre sur la vue `hist`")
    p.add_argument("--compacter", metavar="AAAA-MM", help="compacte un mois en un seul fichier")
    args = p.parse_args()

    con = duckdb.connect()
    con.execute(f"CREATE VIEW hist AS SELECT * FROM read_parquet('{GLOB}', hive_partitioning = true, union_by_name = true)")

    if args.compacter:
        cible = LAKE / "compacte" / f"mois={args.compacter}" / f"consolidations_{args.compacter}.parquet"
        cible.parent.mkdir(parents=True, exist_ok=True)
        con.execute(f"""COPY (SELECT * FROM hist WHERE CAST(date AS VARCHAR) LIKE '{args.compacter}-%'
                          ORDER BY date, capteur_id, type)
                        TO '{cible}' (FORMAT PARQUET, COMPRESSION ZSTD)""")
        print(f"Mois {args.compacter} compacté -> {cible}")
        return

    requetes = {"Requête libre": args.sql} if args.sql else REQUETES
    for titre, sql in requetes.items():
        print(f"\n== {titre}")
        print(con.sql(sql))


if __name__ == "__main__":
    main()
