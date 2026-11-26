// Exécuté une seule fois par l'image mongo, au premier démarrage (volume vide).
// Les mêmes index sont aussi (re)créés de façon idempotente par le job Spark
// et par l'API au démarrage : ce script n'est donc pas un point unique de défaillance.
db = db.getSiblingDB("iot");

// --- Mesures brutes (sink idempotent : _id = capteur_id|type|event_time_ms)
db.mesures.createIndex({ capteur_id: 1, type: 1, event_time: -1 }, { name: "capteur_type_time" });
db.mesures.createIndex({ event_time: 1 }, { name: "event_time" });
db.mesures.createIndex({ partition: 1, ctrl: 1, event_time: 1 },
  { name: "detection_en_attente", partialFilterExpression: { ctrl: false } });

// --- Agrégats fenêtrés : clé métier unique (exigence 3.3)
db.agregats.createIndex({ capteur_id: 1, type: 1, fenetre_debut: 1 },
  { unique: true, name: "uniq_capteur_type_fenetre" });
// Index de lecture de l'API (exigence partie 5)
db.agregats.createIndex({ capteur_id: 1, type: 1, fenetre_debut: -1 }, { name: "api_capteur_type_fenetre_desc" });

// --- Alertes
db.alertes.createIndex({ statut: 1, event_time: -1 }, { name: "statut_time" });
db.alertes.createIndex({ capteur_id: 1, type: 1, statut: 1 }, { name: "capteur_type_statut" });

// --- Dead letter queue
db.dlq.createIndex({ horodatage: 1 }, { name: "horodatage" });

// --- Consolidations quotidiennes (upsert idempotent du DAG)
db.consolidations_quotidiennes.createIndex({ date: 1, capteur_id: 1, type: 1 },
  { unique: true, name: "uniq_date_capteur_type" });

print("Index IoT créés");
