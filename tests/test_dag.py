"""
Tests du DAG Airflow (sans MongoDB réel : mongomock).
Lancement : AIRFLOW_HOME=$(mktemp -d) pytest tests/test_dag.py   (apache-airflow 2.9 installé)
"""
from __future__ import annotations

import hashlib
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import mongomock
import pendulum
import pytest

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"
sys.path.insert(0, str(DAGS))


@pytest.fixture()
def env(tmp_path, monkeypatch):
    import consolidation as c
    db = mongomock.MongoClient(tz_aware=True).iot
    monkeypatch.setattr(c, "_db", lambda: db)
    monkeypatch.setattr(c, "DATA_LAKE", tmp_path / "data-lake")
    monkeypatch.setattr(c, "ALERT_LOG", tmp_path / "alertes_airflow.log")
    return c, db, tmp_path


class FakeTI:
    def __init__(self):
        self.xcom = {}
        self.dag_id, self.task_id, self.try_number, self.log_url = "iot_consolidation_quotidienne", "t", 3, "http://x"

    def xcom_pull(self, task_ids):
        return self.xcom[task_ids]


def contexte(c, jour: str, ti: FakeTI):
    ld = pendulum.parse(jour + "T02:00:00+00:00")
    return {"logical_date": ld, "ti": ti, "task_instance": ti, "run_id": f"backfill__{ld.isoformat()}",
            "dag": c.dag}


def semer(db, jour: str, n_par_couple=60):
    rng = random.Random(jour)
    debut = datetime.fromisoformat(jour).replace(tzinfo=timezone.utc)
    docs = []
    for i in range(10):
        for t, base in (("temperature", 21), ("humidite", 45), ("vibration", 50)):
            for k in range(n_par_couple):
                et = debut + timedelta(seconds=k * 1440)
                docs.append({"_id": f"capteur-{i}|{t}|{et.timestamp()}", "capteur_id": f"capteur-{i}", "type": t,
                             "valeur": base + rng.uniform(-1, 1), "event_time": et})
    db.mesures.insert_many(docs)
    db.alertes.insert_one({"capteur_id": "capteur-1", "type": "vibration", "event_time": debut + timedelta(hours=3)})


def executer(c, jour):
    ti = FakeTI()
    ctx = contexte(c, jour, ti)
    ti.xcom["extract"] = c.extract(**ctx)
    ti.xcom["quality_check"] = c.quality_check(**ctx)
    ti.xcom["consolidate"] = c.consolidate(**ctx)
    return c.export_parquet(**ctx)


def empreinte(db, c, jours):
    docs = sorted((d["date"], d["capteur_id"], d["type"], d["nb_mesures"], d["nb_alertes"], round(d["moyenne"], 12))
                  for d in db.consolidations_quotidiennes.find({}, {"_id": 0}))
    fichiers = sorted(str(p.relative_to(c.DATA_LAKE)) for p in (c.DATA_LAKE / "consolidations").rglob("*.parquet"))
    return docs, fichiers


def test_structure_du_dag():
    from airflow.models import DagBag
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.get_dag("iot_consolidation_quotidienne")
    assert [t.task_id for t in dag.topological_sort()] == ["extract", "quality_check", "consolidate", "export_parquet"]
    assert dag.schedule_interval == "0 2 * * *"
    for t in dag.tasks:
        assert t.retries == 2 and t.retry_exponential_backoff and t.on_failure_callback is not None


def test_bornes_depuis_logical_date(env):
    c, _, _ = env
    debut, fin, date = c.bornes_journee({"logical_date": pendulum.parse("2026-11-25T02:00:00+00:00")})
    assert date == "2026-11-25" and fin - debut == timedelta(days=1) and debut.hour == 0


def test_backfill_3_jours_idempotent(env):
    c, db, _ = env
    jours = ["2026-11-23", "2026-11-24", "2026-11-25"]
    for j in jours:
        semer(db, j)
    for j in jours:
        executer(c, j)
    premier = empreinte(db, c, jours)
    for j in jours:                    # 2e backfill complet
        executer(c, j)
    second = empreinte(db, c, jours)
    assert premier == second
    docs, fichiers = second
    assert len(docs) == 3 * 30
    assert fichiers == [f"consolidations/date={j}/consolidation_{j}.parquet" for j in jours]
    assert db.consolidations_quotidiennes.find_one(
        {"date": "2026-11-24", "capteur_id": "capteur-1", "type": "vibration"})["nb_alertes"] == 1


def test_extract_sans_donnees_echoue(env):
    c, _, _ = env
    with pytest.raises(ValueError, match="Aucune mesure"):
        c.extract(**contexte(c, "2026-11-20", FakeTI()))


def test_quality_check_bloquant(env):
    from airflow.exceptions import AirflowFailException
    c, db, _ = env
    semer(db, "2026-11-22", n_par_couple=20)          # 600 mesures < 1000
    db.mesures.insert_one({"_id": "x", "capteur_id": "capteur-0", "type": "humidite", "valeur": 140.0,
                           "event_time": datetime(2026, 11, 22, 5, tzinfo=timezone.utc)})
    for k in range(20):
        db.dlq.insert_one({"raw": "{", "raison": "json_invalide",
                           "horodatage": datetime(2026, 11, 22, 6, k, tzinfo=timezone.utc)})
    ti = FakeTI()
    ctx = contexte(c, "2026-11-22", ti)
    ti.xcom["extract"] = c.extract(**ctx)
    with pytest.raises(AirflowFailException) as exc:
        c.quality_check(**ctx)
    msg = str(exc.value)
    assert "volume insuffisant" in msg and "hors bornes" in msg and "DLQ" in msg


def test_callback_echec(env):
    c, _, tmp = env
    ti = FakeTI()
    c.on_failure({**contexte(c, "2026-11-22", ti), "exception": RuntimeError("boom")})
    assert "boom" in (tmp / "alertes_airflow.log").read_text()
