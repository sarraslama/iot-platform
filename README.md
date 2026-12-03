# IoT Platform — pipeline temps réel et batch de mesures de capteurs

Plateforme de data engineering conteneurisée : **10 capteurs simulés × 3 grandeurs**
(température, humidité, vibration) → **Kafka** → **Spark Structured Streaming** (fenêtres
glissantes, watermark, détection d'anomalies) → **MongoDB** → **Airflow** (consolidation
quotidienne, contrôle qualité, export Parquet) → **API REST FastAPI**.

```
 service-producer ──▶ service-kafka ──▶ service-spark ──▶ service-db ──▶ service-airflow ──▶ data-lake/ (Parquet)
  10 capteurs x 3      iot.mesures       2 requêtes :       MongoDB 7     DAG 02:00 :
  1 mesure / 500 ms    6 partitions      [brut]  mesures,    mesures        extract >> quality_check
  clé = capteur_id     clé capteur_id            dlq, alertes agregats       >> consolidate >> export_parquet
                       KRaft             [agregats] 30s/10s alertes
                                          watermark 1 min    dlq          service-api (FastAPI :3001)
                                          upsert idempotent  consolid.    └─ service-proxy (Nginx :8081, bonus)
```

| Service | Image / build | Port hôte | Utilisateur d'exécution |
|---|---|---|---|
| `service-kafka` | `confluentinc/cp-kafka:7.6.0` (KRaft) | 29092 | `appuser` (image) |
| `service-kafka-init` | idem, one-shot : crée le topic 6 partitions | — | `appuser` |
| `service-producer` | `./producer` (python:3.11-slim) | — | `app` |
| `service-spark` | `./spark` (apache/spark-py:v3.4.0) | — | `spark` (uid 185, image) |
| `service-db` | `mongo:7.0` | 27017 | `mongodb` (image) |
| `service-airflow` | `./airflow` (apache/airflow:2.9.3) | 8080 | `airflow` (image) |
| `service-api` | `./api` (python:3.11-slim) | 3001 | `app` |
| `service-proxy` *(bonus)* | `nginxinc/nginx-unprivileged:alpine` | 8081 | `nginx` (uid 101) |
| `service-tests` *(profil `tests`)* | `./tests` | — | `app` |

---

## 1. Lancement

**Prérequis** : Docker ≥ 24 avec Compose v2, ~6 Go de RAM libres pour Docker.

```bash
git clone https://github.com/sarraslama/iot-platform.git
cd iot-platform
cp .env.example .env            # toutes les variables sont documentées dans ce fichier
docker compose up --build -d
docker compose ps               # attendre que tous les services soient "healthy" (~2 min)
```

| Accès | URL |
|---|---|
| API (Swagger) | http://localhost:3001/docs |
| API via Nginx (bonus) | http://localhost:8081/api/capteurs |
| Airflow | http://localhost:8080 — `admin` / `admin` (cf. `.env`) |
| MongoDB | `mongosh mongodb://localhost:27017/iot` |
| Kafka (depuis l'hôte) | `localhost:29092` |

Arrêt : `docker compose down` (les volumes sont conservés) — remise à zéro complète : `docker compose down -v`.

### Vérifications rapides (grille d'évaluation)

```bash
# Conteneurisation : utilisateurs non-root et healthchecks
for s in producer spark airflow api; do
  echo "$s -> $(docker inspect --format '{{.Config.User}}' $(docker compose ps -q service-$s | head -1))"; done
docker compose ps --format 'table {{.Service}}\t{{.Status}}'

# Kafka : 6 partitions, puis consommation témoin d'UNE partition (clé = capteur_id)
docker compose exec service-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic iot.mesures
docker compose exec service-kafka kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic iot.mesures --partition 0 --offset latest --max-messages 9 --property print.key=true --property print.partition=true

# Fenêtrage : agrégats par (capteur_id, type), fenêtres de 30 s alignées sur 10 s
docker compose exec service-db mongosh iot --quiet --eval \
  'db.agregats.find({capteur_id:"capteur-1", type:"temperature"},{_id:0,maj_le:0}).sort({fenetre_debut:-1}).limit(4)'

# Index exigés
docker compose exec service-db mongosh iot --quiet --eval 'db.agregats.getIndexes().map(i => i.key)'

# API
curl -s localhost:3001/api/capteurs | head -c 600; echo
curl -s "localhost:3001/api/capteurs/capteur-1/agregats?type=vibration&taille=3"
curl -s "localhost:3001/api/alertes?statut=active&taille=5"
curl -s "localhost:3001/api/consolidations?date=2026-11-25"
```

Répartition des capteurs sur les 6 partitions (hash murmur2 de Kafka, calculé) :

| Partition | 0 | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|---|
| Capteurs | 1, 4, 5, 8 | 3, 6 | 0, 2, 7 | — | — | 9 |

---

## 2. Démonstrations de soutenance

### 2.1 Cas limites (partie 2.2)

```bash
docker compose run --rm service-tests tests/inject_edge_cases.py      # trace -> tests/traces/inject_<run>.jsonl
sleep 90                                                              # laisser passer le watermark
docker compose run --rm service-tests tests/verifier_cas_limites.py   # rapport -> tests/traces/*.rapport.txt
```

| Scénario | Capteur de test | Comportement attendu | Où l'observer |
|---|---|---|---|
| Retards 5–45 s | `capteur-test-tardif` | intégrés aux fenêtres (< watermark 1 min) | `agregats` : `nb_mesures` |
| Retards 100 et 150 s | `capteur-test-tardif` | **écartés** des agrégats, conservés en brut | absents d'`agregats`, présents dans `mesures` |
| Désordre (event_time non monotone) | `capteur-test-desordre` | intégrés à la bonne fenêtre (temps événementiel) | `agregats` |
| Doublons stricts | `capteur-test-doublon` | neutralisés (comptés une fois) | `mesures` (5 docs), `agregats` |
| Malformés (11 cas) | `capteur-test-malforme` | collection `dlq` (brut + raison + horodatage) | `dlq` |
| Pics > 2σ | `capteur-0..9` | alerte `active` puis `resolue` | `alertes` |

Chaque scénario utilise un capteur dédié : les fenêtres attendues se calculent à partir de la trace et
le script compare **attendu / réel** fenêtre par fenêtre.

### 2.2 Crash et reprise de Spark (partie 3.3)

```bash
./tools/demo_reprise.sh
```
Le script (1) photographie les fenêtres **définitives** (fin < maintenant − 90 s, donc derrière le
watermark), (2) fait un `docker kill` du conteneur Spark pendant l'ingestion, (3) le redémarre
20 s plus tard : il reprend **depuis son checkpoint**, (4) recompte. Résultat attendu : même nombre de
fenêtres et même somme de `nb_mesures` (aucune perte), 0 clé en doublon, et les messages publiés pendant
la panne sont rattrapés. La DLQ se vérifie avec `db.dlq.find().sort({horodatage:-1}).limit(5)`.

> `docker kill` est un arrêt manuel : la politique `restart: unless-stopped` ne relance pas le
> conteneur, d'où le `docker start`. Un crash réel du processus (OOM, exception JVM) est relancé
> automatiquement par Docker.

### 2.3 Passage à l'échelle (partie 3.4)

```bash
SPARK_INSTANCES=2 docker compose up -d --scale service-spark=2
docker compose logs service-spark | grep "slot"     # slot 0 -> partitions [0, 2, 4], slot 1 -> [1, 3, 5]
docker compose exec service-db mongosh iot --quiet --eval \
  'db.agregats.aggregate([{$match:{fenetre_fin:{$lt:new Date(Date.now()-90000)}, capteur_id:/^capteur-[0-9]$/}},
     {$group:{_id:"$nb_mesures", fenetres:{$sum:1}}}, {$sort:{_id:-1}}])'
# => les fenêtres pleines contiennent exactement 60 mesures (2/s x 30 s) : aucune fenêtre coupée en deux
```

### 2.4 Backfill Airflow de 3 jours, exécuté deux fois (partie 4.2)

```bash
docker compose run --rm service-tests tests/seed_historique.py --jours 3   # 43 200 mesures / jour via Kafka
sleep 60                                                                   # ingestion par Spark
./tools/demo_backfill.sh $(date -u -d '-3 days' +%F) $(date -u +%F)        # macOS : date -u -v-3d +%F
```
Le script lance `airflow dags backfill … --reset-dagruns` **deux fois** et compare l'empreinte MD5 des
documents de `consolidations_quotidiennes` : identique, et toujours **un seul fichier Parquet par jour**
(`data-lake/consolidations/date=AAAA-MM-JJ/consolidation_AAAA-MM-JJ.parquet`).
Échec définitif d'une tâche → ligne JSON dans `/opt/airflow/logs/alertes_airflow.log`.

### 2.5 Tests automatisés (sans Docker)

Les briques ont des tests unitaires et d'intégration qui remplacent Kafka par une source fichier et
MongoDB par `mongomock` :

```bash
python3.10 -m venv .venv && . .venv/bin/activate
pip install pyspark==3.4.4 pymongo==4.8.0 mongomock pytest fastapi==0.115.0 httpx duckdb pyarrow
pytest tests/test_streaming.py tests/test_api.py           # Java 11/17 requis pour Spark
pip install "apache-airflow==2.9.3" -c https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.10.txt
AIRFLOW_HOME=$(mktemp -d) airflow db migrate && AIRFLOW_HOME=... pytest tests/test_dag.py
```
Couverture : parsing des 13 cas de rejet, fenêtres 30 s / 10 s, doublons, tardif intégré / écarté,
alerte (référence = fenêtre précédente) puis résolution, rejeu idempotent, slots ; DAG (structure,
retries, bornes depuis la logical date, backfill 3 jours rejoué deux fois, contrôle qualité bloquant,
callback) ; API (routes, filtres, pagination, tri).

---

## 3. Note de décision d'architecture (ADR)

### ADR-01 — Kafka en mode KRaft, un broker, topic créé explicitement
- **Décision** : KRaft (sans ZooKeeper), un nœud broker+controller ; `auto.create.topics.enable=false`
  et un service one-shot `service-kafka-init` crée `iot.mesures` (6 partitions, rétention 48 h, `--if-not-exists`).
- **Pourquoi** : un service de moins à opérer ; ZooKeeper est déprécié depuis Kafka 3.5 et supprimé en 4.0.
  Interdire l'auto-création évite qu'un producteur trop rapide crée un topic à **1** partition.
- **Compromis** : facteur de réplication 1, donc aucune tolérance à la perte du broker. En production :
  3 brokers, `replication.factor=3`, `min.insync.replicas=2`.

### ADR-02 — Clé `capteur_id`, 6 partitions
- Toutes les mesures d'un capteur sont dans une seule partition : elles sont ordonnées et lues par un seul consommateur.
- **Limite constatée** : avec seulement 10 clés, le hash est déséquilibré (partitions 3 et 4 vides,
  partition 0 avec 4 capteurs). À 2 instances, la charge se répartit 7/3. Pistes : plus de capteurs
  (la loi des grands nombres lisse la répartition), plus de partitions, ou un partitionneur explicite.

### ADR-03 — Deux requêtes de streaming distinctes
- `[brut]` sans watermark : toute mesure valide est stockée (même très tardive) et les malformés vont en DLQ.
- `[agregats]` avec watermark 1 min + `dropDuplicates` + fenêtres.
- **Pourquoi** : le watermark ne doit pas faire perdre la donnée brute. Le batch quotidien s'appuie sur
  les mesures brutes, qui sont complètes. **Compromis** : Kafka est lu deux fois (deux checkpoints).

### ADR-04 — Sink `foreachBatch` + `pymongo` (upsert), plutôt que le connecteur Mongo-Spark
- Contrôle fin de l'idempotence (`$setOnInsert` pour les mesures/DLQ/alertes, `$set` sur clé métier
  pour les agrégats), de la DLQ et de la détection dans la même transaction logique de micro-batch.
- **Compromis** : `collect()` vers le driver, borné par `maxOffsetsPerTrigger=20000`. C'est suffisant
  ici (60 messages/s). Au-delà, il faut écrire en `foreachPartition` depuis les exécuteurs.

### ADR-05 — Clés déterministes partout (effectively-once)
| Collection | Clé idempotente |
|---|---|
| `mesures` | `_id = capteur_id|type|event_time_ms` |
| `dlq` | `_id = topic-partition-offset` (un rejeu réécrit le même document) |
| `agregats` | index unique `(capteur_id, type, fenetre_debut)` + upsert |
| `alertes` | `_id` = celui de la mesure fautive |
| `consolidations_quotidiennes` | index unique `(date, capteur_id, type)` + upsert |

### ADR-06 — Détection d'anomalies « différée »
- La référence d'une valeur à l'instant *t* est la fenêtre complète précédente
  `[floor10(t) − 30 s, floor10(t))`, qui ne contient donc jamais la valeur testée.
- Une mesure n'est contrôlée que lorsque la requête `[agregats]` a dépassé *t* + 20 s : la fenêtre de
  référence est alors complète. C'est ce qui évite la course entre les deux requêtes parallèles.
- Pas de détection si la référence a moins de 5 observations, ni si σ = 0.
- Une alerte passe à `resolue` quand une fenêtre complète postérieure à la dernière valeur hors seuil
  a été entièrement contrôlée.
- **Bruit du simulateur** : un bruit gaussien donnerait ~4,6 % de faux positifs avec la règle 2σ
  (P(|Z| > 2)), soit environ 3 alertes/s. Le simulateur utilise un bruit **borné** (sinusoïde à phase
  aléatoire, ~0,03 % de faux positifs mesurés) pour que les anomalies injectées restent lisibles.
  Sur de vrais capteurs, il faudrait un z-score robuste ou un EWMA (bonus non réalisé).

### ADR-07 — Passage à l'échelle par « slots » (bail MongoDB)
- Le source Kafka de Structured Streaming **n'utilise pas** le rééquilibrage des consumer groups :
  chaque application lirait toutes les partitions. Chaque instance réserve donc un slot *k*
  (bail renouvelé toutes les ~7 s, TTL 20 s) et lit uniquement les partitions `p % SPARK_INSTANCES == k`,
  avec son propre checkpoint `/checkpoints/n{N}-slot{k}`.
- Le bail est identifié par le hostname du conteneur, conservé après `docker kill` + `docker start` :
  l'instance reprend son slot et son checkpoint.
- Une instance surnuméraire reste en **standby** et prend le relais si un bail expire.
- **Compromis** : changer `SPARK_INSTANCES` crée de nouveaux checkpoints et retraite le topic depuis
  `earliest`. C'est sans effet sur le résultat (idempotence), mais coûteux en calcul.

### ADR-08 — Airflow « tout-en-un » : SQLite + SequentialExecutor
- La contrainte « six services » exclut un PostgreSQL dédié. Le webserver et le scheduler tournent
  dans le même conteneur, avec une métabase SQLite sur volume. Le DAG est séquentiel
  (`max_active_runs=1`), ce qui convient.
- **Compromis** : pas de parallélisme de tâches. Un `database is locked` reste possible si un backfill
  tourne en même temps que le scheduler. En production : PostgreSQL + LocalExecutor ou CeleryExecutor.
- `catchup=False` par défaut (configurable avec `DAG_CATCHUP`) : au premier démarrage, on n'enchaîne pas
  des dizaines de runs sans données. La rejouabilité passe par un `airflow dags backfill` explicite.

### ADR-09 — Collections MongoDB classiques plutôt que Time Series
- Les collections Time Series n'acceptent pas d'index unique, or l'index unique sur la clé métier
  est exigé et porte l'idempotence. **Piste** : un index TTL sur `mesures` (≈ 5 M documents/jour à
  pleine cadence) une fois les consolidations exportées en Parquet.

### ADR-10 — Temps en UTC de bout en bout
- `event_time` en ms epoch, session Spark en UTC, journée Airflow en UTC.
- Un reporting en heure de Paris décalerait les bornes d'une heure (de deux en été). Il suffirait de
  paramétrer le fuseau dans `bornes_journee`.

---

## 4. Réponses aux questions de réflexion

### Q1 — `depends_on: condition: service_healthy` et reconnexion (partie 1.1)
Un `depends_on` simple attend seulement que le **conteneur** démarre. Kafka met 10 à 20 s à formater
son stockage KRaft, élire son controller et ouvrir ses listeners, et MongoDB quelques secondes à
accepter les connexions. Sans attendre le healthcheck :
- `service-producer` échouerait avec `NoBrokersAvailable` (boucle de redémarrages) ;
- `service-spark` échouerait au démarrage de la requête (métadonnées Kafka introuvables) et à la
  création des index MongoDB.

On attend aussi `service-kafka-init: service_completed_successfully` : le topic doit exister **avec
6 partitions** avant que quiconque n'y écrive ou n'y lise.

Le healthcheck ne protège que le démarrage. En cours d'exécution :
- **Producteur** : `acks=all` + `retries=10` + `reconnect_backoff_max_ms=10 s` dans le client ;
  `max_in_flight_requests_per_connection=1` pour garder l'ordre par partition malgré les retries ;
  connexion initiale avec backoff exponentiel plafonné à 60 s ; après 5 erreurs consécutives, le
  producteur est reconstruit.
- **Spark ↔ Kafka** : le consommateur se reconnecte seul (`reconnect.backoff.max.ms=30 s`). Si la
  requête échoue, une boucle de supervision la relance **depuis le checkpoint** avec un backoff
  exponentiel (5 → 60 s).
- **Spark ↔ MongoDB** : `retryWrites`, `serverSelectionTimeoutMS`. Si l'écriture d'un micro-batch
  échoue, la requête s'arrête **sans** valider les offsets : le batch est rejoué, et le rejeu est
  sans effet de bord grâce aux upserts.
- **Dernier filet** : `restart: unless-stopped`.

**Pourquoi les volumes (TODO du compose)** :
- `spark-checkpoints` contient les offsets Kafka validés **et** l'état des fenêtres et de la
  déduplication. Sans lui, un `docker kill` repartirait de zéro : retraitement complet avec
  `earliest`, ou perte de messages avec `latest`. Les fenêtres en cours seraient perdues.
- `mongo-data` rend les données indépendantes du cycle de vie du conteneur : sans lui, un
  `docker compose down` efface tout.

### Q2 — Pourquoi `key=capteur_id` ? (partie 2.1, question 1)
Kafka envoie une clé toujours vers la même partition (`murmur2(clé) % 6`). Il garantit l'ordre **par
partition**, et une partition n'est lue que par un seul consommateur. Toutes les mesures d'un capteur
sont donc ordonnées et traitées par la même instance.

Sans clé, le partitionneur « sticky » répartit les messages d'un même capteur sur toutes les partitions.
Si deux instances reçoivent chacune une partie des messages de `capteur-3/temperature` :
- chacune calcule **sa propre** fenêtre `[10:00:00, 10:00:30)` sur environ la moitié des mesures, soit
  deux agrégats partiels pour la même clé métier ;
- avec l'upsert, le **dernier écrivain gagne** : on stocke une moyenne, un min/max et un écart-type
  calculés sur 30 mesures au lieu de 60, et la valeur peut changer à chaque micro-batch selon
  l'instance qui écrit en dernier ;
- sans index unique, on obtiendrait **des doublons** ;
- `nb_mesures` est faux, un pic peut être invisible pour l'une des instances, la détection
  s'appuie sur une référence incomplète, et chaque instance a son propre watermark (un même événement
  tardif est accepté par l'une et rejeté par l'autre).

Fusionner correctement deux agrégats partiels (moyennes pondérées, variances combinées) imposerait une
deuxième étape de réduction, c'est-à-dire un shuffle supplémentaire.

### Q3 — Temps événementiel, temps Kafka, temps de traitement (partie 2.1, question 2)
| Horloge | Qui la fixe | Ce qu'elle mesure |
|---|---|---|
| `event_time` | le capteur, au moment de la mesure | quand le phénomène a eu lieu |
| timestamp Kafka | le client producteur (`CreateTime`) ou le broker (`LogAppendTime`) | quand le message a été produit ou écrit dans le log |
| temps de traitement | l'horloge de Spark au micro-batch | quand on l'a calculé |

Ces trois temps divergent dès qu'il y a de la latence réseau, une panne du producteur avec rattrapage,
un rejeu après crash, ou un retard de consommation. Le fenêtrage doit reposer sur **`event_time`** :
- c'est la seule horloge qui a un sens métier (la température *de* 10:00:05) ;
- le résultat est **déterministe et rejouable** : après un `docker kill`, les messages relus retombent
  dans les mêmes fenêtres, alors qu'en temps de traitement ils iraient dans la fenêtre « de la reprise »
  et fausseraient les deux ;
- le watermark borne explicitement le retard accepté (1 min). Au-delà, un événement est écarté de façon
  explicite et observable, pas mal placé sans qu'on le voie.

Corollaire : on rejette en DLQ tout `event_time` situé plus de 5 min dans le futur. Une horloge de
capteur déréglée ferait sinon bondir le watermark, et toutes les mesures normales seraient écartées
comme « tardives ».

### Q4 — Scaling sûr grâce au partitionnement (partie 3.4)
Avec `--scale service-spark=2` et `SPARK_INSTANCES=2`, l'instance du slot 0 lit les partitions
`[0, 2, 4]` et celle du slot 1 lit `[1, 3, 5]`. Comme une partition contient **tous** les messages des
capteurs qui y sont hachés, chaque couple (capteur, type) est entièrement traité par une seule instance :
- ses fenêtres sont complètes, et l'état (fenêtres, déduplication) n'a pas besoin d'être partagé ;
- les ensembles de clés écrites sont **disjoints** : aucune concurrence d'écriture sur un même agrégat ;
- la détection lit des références complètes et ne traite que les mesures de ses partitions.

Avec un topic à **clé aléatoire**, on retrouve le scénario de Q2 : chaque instance voit une partie des
mesures de chaque capteur, produit des agrégats partiels pour les mêmes clés et les écrase
mutuellement. Le résultat devient faux et instable. Il faudrait alors repartitionner par
`(capteur_id, type)` dans Spark (shuffle) dans **une seule** application distribuée, ce qui est
exactement ce que fait le cluster Spark, et non deux applications indépendantes.

### Q5 — Moyenne batch vs moyenne des fenêtres streaming (partie 4.2)
Requête de comparaison pour une journée :
```js
// mongosh iot
const d = "2026-11-25", c = "capteur-1", t = "temperature";
const debut = new Date(d + "T00:00:00Z"), fin = new Date(debut.getTime() + 86400000);
const batch = db.consolidations_quotidiennes.findOne({date: d, capteur_id: c, type: t}).moyenne;
const [s] = db.agregats.aggregate([{$match: {capteur_id: c, type: t, fenetre_debut: {$gte: debut, $lt: fin}}},
  {$group: {_id: null, simple: {$avg: "$moyenne"},
            ponderee: {$sum: {$multiply: ["$moyenne", "$nb_mesures"]}}, n: {$sum: "$nb_mesures"}}}]).toArray();
printjson({batch, fenetres_moyenne_simple: s.simple, fenetres_ponderee: s.ponderee / s.n});
```
**Elles divergent**, pour plusieurs raisons :
1. **Événements tardifs au-delà du watermark** : écartés des fenêtres, mais présents dans `mesures`,
   donc dans le batch. C'est le cas de l'historique injecté par `seed_historique.py`, ou d'un capteur
   qui se reconnecte après plus d'une minute de coupure.
2. **Fenêtres à cheval sur minuit** : `[23:59:40, 00:00:10)` mélange deux journées. Selon qu'on
   rattache la fenêtre par son début ou sa fin, on ajoute ou on retire des mesures de J−1 et de J.
3. **Pondération** : la moyenne simple des moyennes de fenêtres donne le même poids à une fenêtre de
   12 mesures (panne, démarrage) qu'à une fenêtre de 60. Il faut pondérer par `nb_mesures`.
4. **Chevauchement** : avec un pas de 10 s, chaque mesure appartient à **3** fenêtres. Une moyenne
   pondérée des fenêtres reste proche de la moyenne réelle, mais pondère moins les mesures des bords
   de la journée.
5. **Doublons et DLQ** : traités de façon identique des deux côtés (même clé de déduplication), donc
   pas de divergence de ce côté.

**Source de vérité pour un reporting réglementaire : la consolidation batch.** Elle est calculée sur
**toutes** les mesures brutes de la journée calendaire, y compris les tardives. Ses bornes sont exactes
et dérivées de la logical date. Elle passe un **contrôle qualité bloquant**, elle est **rejouable à
l'identique** (backfill idempotent) et elle est archivée en Parquet immuable et daté. Le streaming sert
la supervision opérationnelle : il est rapide, mais approché par construction (watermark).

### Q6 — Index composé `{capteur_id: 1, type: 1, fenetre_debut: -1}` (partie 5)
La requête de l'API `GET /api/capteurs/{id}/agregats?type=…&debut=…&fin=…` est de la forme
`find({capteur_id: =, type: =, fenetre_debut: {$gte, $lt}}).sort({fenetre_debut: -1}).skip().limit()`.
- Avec l'index composé, MongoDB descend directement dans la sous-plage `capteur_id = X, type = Y`. Les
  entrées y sont **déjà triées** par `fenetre_debut` décroissant : il parcourt la plage demandée et
  s'arrête après `limit` documents (règle **ESR** : Égalité, puis tri, puis plage). Aucun tri en
  mémoire (`SORT` bloquant), et le nombre de clés examinées est à peu près égal au nombre de documents
  renvoyés.
- Avec trois index séparés, le planificateur n'en utilise en général **qu'un seul** (l'intersection
  d'index est rarement retenue). Il doit lire tous les agrégats du capteur, filtrer `type` après
  `FETCH`, puis **trier en mémoire** (limite de 100 Mo), et ce coût grandit avec l'historique.
- **Préfixe d'index** : le même index sert aussi les requêtes sur `{capteur_id}` seul et sur
  `{capteur_id, type}`. Il ne sert pas une requête sur `type` seul ou `fenetre_debut` seul.
- **Ordre de tri** : `-1` correspond au tri « plus récent d'abord » de l'API. Pour un tri sur un seul
  champ, MongoDB peut parcourir l'index dans les deux sens. Le sens compte dès qu'on trie sur
  plusieurs champs avec des directions mixtes.
- Sans filtre `type`, l'API envoie `type: {$in: [3 types]}`. MongoDB parcourt alors 3 sous-plages déjà
  triées et les fusionne (`SORT_MERGE`), toujours sans tri en mémoire.
- L'index unique `{capteur_id: 1, type: 1, fenetre_debut: 1}` (exigence 3.3) pourrait techniquement
  servir aussi, puisqu'il est parcourable à l'envers. Les deux sont conservés pour respecter le sujet.
  C'est un coût d'écriture assumé, à supprimer en production.

---

## 5. Modèle de données (MongoDB `iot`)

| Collection | Contenu | Écrit par |
|---|---|---|
| `mesures` | mesures brutes valides (+ `partition`, `offset`, `ctrl`) | Spark `[brut]` |
| `dlq` | `raw`, `raison`, `horodatage`, `topic/partition/offset` | Spark `[brut]` |
| `agregats` | `capteur_id, type, fenetre_debut/fin, moyenne, minimum, maximum, ecart_type, nb_mesures` | Spark `[agregats]` |
| `alertes` | valeur, fenêtre de référence, `ecart_sigma`, `statut` active/resolue | Spark `[brut]` |
| `consolidations_quotidiennes` | stats journalières par (capteur, type) + `nb_alertes` | Airflow |
| `spark_instances` | baux des slots Spark | Spark |

Raisons de rejet DLQ : `json_invalide`, `json_non_objet`, `message_vide`, `champ_manquant:<champ>`,
`type_inconnu`, `valeur_non_numerique` (texte, NaN, ±Inf), `event_time_invalide`, `event_time_futur`.

## 6. Limites et pistes d'amélioration
- Kafka et MongoDB mono-nœud (pas de réplication). Il faudrait un replica set Mongo et 3 brokers.
- Collecte vers le driver Spark : passer en `foreachPartition` au-delà de ~10⁴ messages par batch.
- Détection ±2σ sensible au bruit à queue lourde : z-score robuste (médiane/MAD) ou EWMA.
- Pas de schéma versionné : il faudrait un Schema Registry (Avro/Protobuf) et des contrats de données.
- Sécurité : aucune authentification sur Kafka, MongoDB ni l'API. Il faudrait SASL/TLS, des
  utilisateurs Mongo et une clé d'API.
- Rétention : `mesures` grossit d'environ 5 M documents/jour. Il faudrait un TTL après export Parquet
  et une compaction mensuelle (`tools/datalake_duckdb.py --compacter AAAA-MM`).

## 7. Bonus réalisés
- **+2 Nginx non-root** : `service-proxy`, image `nginx-unprivileged`, port interne 8081, rate limiting.
- **+1 Data lake via DuckDB** : `docker compose exec service-airflow python /opt/airflow/tools/datalake_duckdb.py`
  (requêtes analytiques sur tout l'historique Parquet, compaction mensuelle).

## 8. Arborescence
```
iot-platform/
├── docker-compose.yml          ├── spark/   Dockerfile, jobs/streaming.py
├── README.md  .env.example     ├── airflow/ Dockerfile, start.sh, dags/consolidation.py
├── db/init-mongo.js            ├── api/     Dockerfile, src/main.py
├── nginx/default.conf          ├── tests/   inject_edge_cases.py, verifier_cas_limites.py,
├── producer/ Dockerfile,       │            seed_historique.py, test_*.py, traces/
│   src/producer.py             └── tools/   demo_reprise.sh, demo_backfill.sh, datalake_duckdb.py
```
