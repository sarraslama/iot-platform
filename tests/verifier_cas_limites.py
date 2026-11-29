#!/usr/bin/env python3
"""
Vérifie dans MongoDB le devenir des messages injectés par inject_edge_cases.py.

    docker compose run --rm service-tests tests/verifier_cas_limites.py            # dernière trace
    docker compose run --rm service-tests tests/verifier_cas_limites.py inject_XXXX.jsonl

Pour chaque capteur de test, on recalcule les fenêtres 30 s / pas 10 s attendues
à partir de la trace, et on les compare aux documents de la collection agregats.
Le rapport est affiché et enregistré à côté de la trace (*.rapport.txt).
"""
from __future__ import annotations

import json
import os
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from pymongo import MongoClient

MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017/iot")
TRACES = Path(__file__).resolve().parent / "traces"
FENETRE, PAS = 30_000, 10_000


def fenetres_attendues(event_times: list[int]) -> dict[int, int]:
    attendu = defaultdict(int)
    for et in event_times:
        premier = (et // PAS) * PAS - FENETRE + PAS
        for debut in range(premier, et + 1, PAS):
            if debut <= et < debut + FENETRE:
                attendu[debut] += 1
    return dict(attendu)


def iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%H:%M:%S")


def main() -> int:
    if len(sys.argv) > 1:
        trace = Path(sys.argv[1])
        if not trace.exists():
            trace = TRACES / sys.argv[1]
    else:
        traces = sorted(TRACES.glob("inject_*.jsonl"))
        if not traces:
            print("Aucune trace trouvée dans tests/traces/")
            return 1
        trace = traces[-1]
    lignes = [json.loads(l) for l in trace.read_text(encoding="utf-8").splitlines() if l.strip()]
    run_id = lignes[0]["run_id"]
    db = MongoClient(MONGO_URL, tz_aware=True).get_default_database()
    sortie: list[str] = []
    say = lambda s="": (print(s), sortie.append(s))  # noqa: E731
    ok_global = True

    say(f"=== Vérification du run {run_id} ({len(lignes)} messages) — {datetime.now(timezone.utc).isoformat(timespec='seconds')}")

    # ---------------------------------------------------------------- fenêtres
    par_capteur = defaultdict(list)
    for l in lignes:
        if l["scenario"] in ("tardifs", "desordre", "doublons"):
            par_capteur[(l["scenario"], l["cle"], json.loads(l["payload"])["type"])].append(l)

    for (scenario, capteur, type_), evts in par_capteur.items():
        say(f"\n--- {scenario} : {capteur}/{type_}")
        distincts = sorted({e["event_time"] for e in evts})
        bruts = db.mesures.count_documents({"capteur_id": capteur, "type": type_, "source": f"inject:{run_id}"})
        say(f"mesures brutes stockées : {bruts} (messages envoyés : {len(evts)}, distincts : {len(distincts)})")
        ok_global &= bruts == len(distincts)

        integres = [e["event_time"] for e in evts
                    if scenario != "tardifs" or e.get("retard_s", 0) <= 45]
        attendu = fenetres_attendues(sorted(set(integres)))
        reel = {int(a["fenetre_debut"].timestamp() * 1000): a["nb_mesures"]
                for a in db.agregats.find({"capteur_id": capteur, "type": type_})}
        say(f"{'fenêtre':<21} {'attendu':>8} {'réel':>6}")
        for debut in sorted(set(attendu) | set(reel)):
            a, r = attendu.get(debut, 0), reel.get(debut, 0)
            statut = "OK" if a == r else "ÉCART"
            ok_global &= a == r
            say(f"[{iso(debut)}-{iso(debut + FENETRE)})  {a:>8} {r:>6}  {statut}")
        if scenario == "tardifs":
            for e in evts:
                dans = [d for d in reel if d <= e["event_time"] < d + FENETRE]
                verdict = "intégré à %d fenêtre(s)" % len(dans) if dans else "écarté par le watermark"
                say(f"  retard {e['retard_s']:>3}s  event_time {iso(e['event_time'])}  -> {verdict}")

    # ---------------------------------------------------------------- DLQ
    attendus = [l["raison_attendue"] for l in lignes if l["scenario"] == "malformes"]
    if attendus:
        say("\n--- malformés : collection dlq")
        docs = list(db.dlq.find({"raw": {"$regex": f"inject:{run_id}"}}).sort("offset", 1))
        for d in docs:
            say(f"  p{d['partition']}@{d['offset']:<8} {d['raison']:<28} {d['raw'][:70]}")
        say(f"{len(docs)} / {len(attendus)} messages malformés présents en DLQ")
        ok_global &= sorted(d["raison"] for d in docs) == sorted(attendus)

    # ---------------------------------------------------------------- alertes
    nb_anom = sum(1 for l in lignes if l["scenario"] == "anomalies")
    if nb_anom:
        say("\n--- anomalies : collection alertes")
        alertes = list(db.alertes.find({"source": f"inject:{run_id}"}))
        for a in alertes:
            say(f"  {a['capteur_id']}/{a['type']} v={a['valeur']} moy_ref={a['reference']['moyenne']:.3f} "
                f"sigma_ref={a['reference']['ecart_type']:.3f} écart={a['ecart_sigma']} sigma  statut={a['statut']}")
        say(f"{len(alertes)} / {nb_anom} anomalies injectées détectées")
        ok_global &= len(alertes) == nb_anom

    say(f"\n=== RÉSULTAT : {'CONFORME' if ok_global else 'ÉCARTS DÉTECTÉS (voir ci-dessus)'}")
    try:
        trace.with_suffix(".rapport.txt").write_text("\n".join(sortie) + "\n", encoding="utf-8")
    except OSError:
        pass
    return 0 if ok_global else 2


if __name__ == "__main__":
    sys.exit(main())
