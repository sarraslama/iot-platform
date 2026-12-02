"""Tests de l'API (mongomock). Lancement : pytest tests/test_api.py"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import mongomock
import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "api"))
from src import main  # noqa: E402

T0 = datetime(2026, 11, 26, 10, 0, tzinfo=timezone.utc)


@pytest.fixture()
def client():
    mc = mongomock.MongoClient("mongodb://x/iot", tz_aware=True)
    main._client = mc
    db = mc.get_default_database()
    for i in range(3):
        for k, t in enumerate(main.TYPES):
            for s in range(3):
                db.mesures.insert_one({"capteur_id": f"capteur-{i}", "type": t, "valeur": 10 * k + s,
                                       "event_time": T0 + timedelta(seconds=s)})
            for w in range(5):
                db.agregats.insert_one({"capteur_id": f"capteur-{i}", "type": t,
                                        "fenetre_debut": T0 + timedelta(seconds=10 * w),
                                        "fenetre_fin": T0 + timedelta(seconds=10 * w + 30), "moyenne": 1.0,
                                        "nb_mesures": 60})
    db.alertes.insert_many([
        {"capteur_id": "capteur-1", "type": "vibration", "statut": "active", "event_time": T0 + timedelta(minutes=2)},
        {"capteur_id": "capteur-2", "type": "humidite", "statut": "resolue", "event_time": T0 + timedelta(minutes=1)},
        {"capteur_id": "capteur-0", "type": "humidite", "statut": "active", "event_time": T0},
    ])
    db.consolidations_quotidiennes.insert_one({"date": "2026-11-25", "capteur_id": "capteur-0", "type": "humidite",
                                              "moyenne": 45.1, "nb_mesures": 172800, "nb_alertes": 3})
    with TestClient(main.app) as c:
        yield c


def test_health(client):
    assert client.get("/health").json()["status"] == "ok"


def test_capteurs(client):
    r = client.get("/api/capteurs").json()
    assert r["total"] == 3
    dm = r["items"][0]["derniere_mesure"]
    assert set(dm) == set(main.TYPES) and dm["humidite"]["valeur"] == 12


def test_agregats_filtres_et_pagination(client):
    r = client.get("/api/capteurs/capteur-1/agregats", params={"type": "vibration", "taille": 2}).json()
    assert r["total"] == 5 and r["pages"] == 3 and len(r["items"]) == 2
    assert r["items"][0]["fenetre_debut"] > r["items"][1]["fenetre_debut"]     # tri décroissant
    r = client.get("/api/capteurs/capteur-1/agregats",
                   params={"debut": (T0 + timedelta(seconds=10)).isoformat(),
                           "fin": (T0 + timedelta(seconds=30)).isoformat()}).json()
    assert r["total"] == 2 * 3      # 2 fenêtres x 3 types
    assert client.get("/api/capteurs/inconnu/agregats").status_code == 404
    assert client.get("/api/capteurs/capteur-1/agregats", params={"type": "pression"}).status_code == 422


def test_alertes(client):
    r = client.get("/api/alertes").json()
    assert [a["capteur_id"] for a in r["items"]] == ["capteur-1", "capteur-2", "capteur-0"]
    r = client.get("/api/alertes", params={"statut": "active"}).json()
    assert r["total"] == 2 and all(a["statut"] == "active" for a in r["items"])


def test_consolidations(client):
    r = client.get("/api/consolidations", params={"date": "2026-11-25"}).json()
    assert r["total"] == 1 and r["items"][0]["nb_mesures"] == 172800
    assert client.get("/api/consolidations", params={"date": "25/11"}).status_code == 422
