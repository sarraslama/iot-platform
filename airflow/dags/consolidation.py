"""
DAG iot_consolidation_quotidienne — consolidation batch de la journée J-1.

    extract >> quality_check >> consolidate >> export_parquet

Journée traitée = jour calendaire (UTC) de la logical date du run :
    run planifié le 27/11 à 02:00  ->  logical_date = 26/11 02:00  ->  journée [26/11 00:00, 27/11 00:00)
Les bornes ne dépendent JAMAIS de datetime.now() : un run rejoué (retry, clear, backfill)
retraite exactement la même journée.

Idempotence de bout en bout :
  - extract        : réécrit le fichier de staging de la journée (remplacement atomique)
  - consolidate    : upsert sur (date, capteur_id, type) dans consolidations_quotidiennes
                     + suppression des couples qui n'existent plus pour cette date
  - export_parquet : un seul fichier par partition date=YYYY-MM-DD, remplacé atomiquement
"""
from __future__ import annotations

import json
import logging
import os
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

MONGO_URL = os.getenv("MONGO_URL", "mongodb://service-db:27017/iot")
DATA_LAKE = Path(os.getenv("DATA_LAKE_DIR", "/opt/airflow/data-lake"))
ALERT_LOG = Path(os.getenv("AIRFLOW_ALERT_LOG", "/opt/airflow/logs/alertes_airflow.log"))
QC_VOLUME_MIN = int(os.getenv("QC_VOLUME_MIN", "1000"))
QC_DLQ_TAUX_MAX = float(os.getenv("QC_DLQ_TAUX_MAX", "0.02"))
CATCHUP = os.getenv("DAG_CATCHUP", "false").lower() == "true"

BORNES_PHYSIQUES = {               # mêmes bornes que le simulateur
    "temperature": (-40.0, 125.0),
    "humidite": (0.0, 100.0),
    "vibration": (0.0, 1000.0),
}


# ------------------------------------------------------------------------ outils
def _db():
    from pymongo import MongoClient
    return MongoClient(MONGO_URL, serverSelectionTimeoutMS=10_000, tz_aware=True).get_default_database()


def bornes_journee(context) -> tuple[datetime, datetime, str]:
    """[J 00:00, J+1 00:00) en UTC, J = date de la logical date (et non l'heure d'exécution)."""
    jour = context["logical_date"].in_timezone("UTC").start_of("day")
    debut = datetime(jour.year, jour.month, jour.day, tzinfo=timezone.utc)
    return debut, debut + timedelta(days=1), debut.date().isoformat()


def staging_path(date: str) -> Path:
    return DATA_LAKE / "staging" / f"date={date}" / "mesures.parquet"


def ecrire_atomique(table, cible: Path) -> None:
    """Écrit dans un fichier temporaire du même dossier puis renomme (os.replace est atomique) :
    un lecteur ne voit jamais de fichier à moitié écrit, et un rejeu remplace l'ancien."""
    import pyarrow.parquet as pq
    cible.parent.mkdir(parents=True, exist_ok=True)
    tmp = cible.with_suffix(".tmp")
    pq.write_table(table, tmp, compression="snappy")
    os.replace(tmp, cible)


def on_failure(context) -> None:
    """Appelé uniquement après épuisement des retries (échec définitif)."""
    ti = context["task_instance"]
    ligne = {
        "horodatage": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "dag_id": ti.dag_id, "task_id": ti.task_id, "run_id": context["run_id"],
        "logical_date": context["logical_date"].isoformat(), "tentative": ti.try_number,
        "erreur": str(context.get("exception")), "log_url": ti.log_url,
    }
    ALERT_LOG.parent.mkdir(parents=True, exist_ok=True)
    with ALERT_LOG.open("a", encoding="utf-8") as f:
        f.write(json.dumps(ligne, ensure_ascii=False) + "\n")
    log.error("ALERTE échec définitif : %s", ligne)


# ------------------------------------------------------------------------ tâches
def extract(**context) -> dict:
    """Extrait les mesures brutes de J-1 vers un fichier de staging Parquet (par lots)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    debut, fin, date = bornes_journee(context)
    db = _db()
    filtre = {"event_time": {"$gte": debut, "$lt": fin}}
    schema = pa.schema([("capteur_id", pa.string()), ("type", pa.string()), ("valeur", pa.float64()),
                        ("event_time", pa.timestamp("ms", tz="UTC"))])
    cible = staging_path(date)
    cible.parent.mkdir(parents=True, exist_ok=True)
    tmp = cible.with_suffix(".tmp")
    n = 0
    curseur = db.mesures.find(filtre, {"_id": 0, "capteur_id": 1, "type": 1, "valeur": 1, "event_time": 1},
                              batch_size=50_000)
    with pq.ParquetWriter(tmp, schema, compression="snappy") as writer:
        lot = []
        for doc in curseur:
            lot.append(doc)
            if len(lot) == 100_000:
                writer.write_table(pa.Table.from_pylist(lot, schema=schema))
                n += len(lot)
                lot = []
        if lot:
            writer.write_table(pa.Table.from_pylist(lot, schema=schema))
            n += len(lot)
    if n == 0:
        tmp.unlink(missing_ok=True)
        raise ValueError(f"Aucune mesure trouvée pour la journée {date} ([{debut}, {fin}))")
    os.replace(tmp, cible)
    log.info("extract %s : %d mesures -> %s", date, n, cible)
    return {"date": date, "nb_mesures": n, "staging": str(cible)}


def quality_check(**context) -> dict:
    import duckdb

    debut, fin, date = bornes_journee(context)
    info = context["ti"].xcom_pull(task_ids="extract")
    con = duckdb.connect()
    src = f"read_parquet('{info['staging']}')"

    volume = con.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    cas = " OR ".join(f"(type = '{t}' AND (valeur < {lo} OR valeur > {hi}))" for t, (lo, hi) in BORNES_PHYSIQUES.items())
    hors_bornes = con.execute(f"""
        SELECT type, count(*) AS n, min(valeur), max(valeur) FROM {src}
        WHERE ({cas}) OR valeur IS NULL OR type NOT IN ({",".join(f"'{t}'" for t in BORNES_PHYSIQUES)})
        GROUP BY type""").fetchall()
    nb_dlq = _db().dlq.count_documents({"horodatage": {"$gte": debut, "$lt": fin}})
    taux_dlq = nb_dlq / (volume + nb_dlq) if (volume + nb_dlq) else 0.0

    erreurs = []
    if volume < QC_VOLUME_MIN:
        erreurs.append(f"volume insuffisant : {volume} mesures < {QC_VOLUME_MIN} attendues")
    if hors_bornes:
        details = ", ".join(f"{t}: {n} valeurs (min {mn}, max {mx})" for t, n, mn, mx in hors_bornes)
        erreurs.append(f"valeurs hors bornes physiques : {details}")
    if taux_dlq >= QC_DLQ_TAUX_MAX:
        erreurs.append(f"taux de DLQ trop élevé : {taux_dlq:.2%} ({nb_dlq} messages) >= {QC_DLQ_TAUX_MAX:.0%}")

    rapport = {"date": date, "volume": volume, "hors_bornes": len(hors_bornes), "nb_dlq": nb_dlq,
               "taux_dlq": round(taux_dlq, 5)}
    log.info("quality_check %s : %s", date, rapport)
    if erreurs:
        # Échec BLOQUANT : les données sont fausses, un retry ne changerait rien.
        raise AirflowFailException(f"Contrôle qualité KO pour {date} : " + " | ".join(erreurs))
    return rapport


def consolidate(**context) -> dict:
    import duckdb
    from pymongo import UpdateOne

    debut, fin, date = bornes_journee(context)
    info = context["ti"].xcom_pull(task_ids="extract")
    db = _db()

    stats = duckdb.connect().execute(f"""
        SELECT capteur_id, type, avg(valeur), min(valeur), max(valeur), stddev_samp(valeur), count(*)
        FROM read_parquet('{info['staging']}') GROUP BY capteur_id, type ORDER BY capteur_id, type
    """).fetchall()

    alertes = {(a["_id"]["c"], a["_id"]["t"]): a["n"] for a in db.alertes.aggregate([
        {"$match": {"event_time": {"$gte": debut, "$lt": fin}}},
        {"$group": {"_id": {"c": "$capteur_id", "t": "$type"}, "n": {"$sum": 1}}},
    ])}

    ops, cles = [], []
    for capteur_id, type_, moy, mn, mx, et, n in stats:
        cle = {"date": date, "capteur_id": capteur_id, "type": type_}
        cles.append((capteur_id, type_))
        ops.append(UpdateOne(cle, {"$set": {
            **cle, "jour_debut": debut, "jour_fin": fin,
            # arrondi : l'agrégation parallèle de DuckDB peut varier au dernier bit
            # d'un run à l'autre ; on garantit ainsi des documents strictement identiques
            "moyenne": round(moy, 9), "minimum": mn, "maximum": mx,
            "ecart_type": round(et, 9) if et is not None else None,
            "nb_mesures": n, "nb_alertes": alertes.get((capteur_id, type_), 0),
            # dépend uniquement des données : deux rejeux donnent un document identique
            "source": {"collection": "mesures", "dag_id": context["dag"].dag_id},
        }}, upsert=True))
    if ops:
        db.consolidations_quotidiennes.bulk_write(ops, ordered=False)
    # couples présents lors d'un run précédent mais plus dans les données : on les retire
    supprimes = db.consolidations_quotidiennes.delete_many({
        "date": date, "$nor": [{"capteur_id": c, "type": t} for c, t in cles] or [{}]}).deleted_count
    log.info("consolidate %s : %d couples (capteur, type) upsertés, %d obsolètes supprimés", date, len(ops), supprimes)
    return {"date": date, "nb_couples": len(ops)}


def export_parquet(**context) -> str:
    import pyarrow as pa

    _, _, date = bornes_journee(context)
    docs = list(_db().consolidations_quotidiennes.find({"date": date}, {"_id": 0, "source": 0})
                .sort([("capteur_id", 1), ("type", 1)]))
    if not docs:
        raise ValueError(f"Aucune consolidation à exporter pour {date}")
    table = pa.Table.from_pylist([{
        "date": d["date"], "capteur_id": d["capteur_id"], "type": d["type"],
        "moyenne": d["moyenne"], "minimum": d["minimum"], "maximum": d["maximum"],
        "ecart_type": d["ecart_type"], "nb_mesures": d["nb_mesures"], "nb_alertes": d["nb_alertes"],
    } for d in docs]).replace_schema_metadata({
        "genere_le": datetime.now(timezone.utc).isoformat(timespec="seconds"),  # horodatage du fichier
        "dag_run": context["run_id"],
    })
    partition = DATA_LAKE / "consolidations" / f"date={date}"
    cible = partition / f"consolidation_{date}.parquet"
    try:
        ecrire_atomique(table, cible)
        # exactement un fichier par jour : on retire tout autre fichier de la partition
        for f in partition.iterdir():
            if f != cible:
                f.unlink() if f.is_file() else shutil.rmtree(f)
    except OSError as exc:
        raise RuntimeError(f"Écriture impossible dans le data lake ({cible}) : {exc}") from exc
    log.info("export_parquet %s : %d lignes -> %s", date, table.num_rows, cible)
    return str(cible)


# ------------------------------------------------------------------------ DAG
default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,     # 30 s, puis ~60 s (avec jitter)
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": on_failure,     # échec définitif uniquement
    "execution_timeout": timedelta(hours=1),
}

with DAG(
    dag_id="iot_consolidation_quotidienne",
    description="Consolidation quotidienne des mesures IoT (J-1) : extraction, qualité, stats, Parquet",
    schedule="0 2 * * *",                  # chaque jour à 02:00 UTC
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=CATCHUP,                       # backfill explicite : airflow dags backfill -s ... -e ...
    max_active_runs=1,                     # SequentialExecutor + SQLite : un run à la fois
    default_args=default_args,
    tags=["iot", "batch"],
    doc_md=__doc__,
) as dag:
    t_extract = PythonOperator(task_id="extract", python_callable=extract)
    t_quality = PythonOperator(task_id="quality_check", python_callable=quality_check)
    t_consolidate = PythonOperator(task_id="consolidate", python_callable=consolidate)
    t_export = PythonOperator(task_id="export_parquet", python_callable=export_parquet)

    t_extract >> t_quality >> t_consolidate >> t_export
