# Plateforme de Supervision IoT en Temps Réel & Batch

Plateforme data engineering conteneurisée permettant l'ingestion temps réel de capteurs industriels (température, humidité, vibration), le calcul d'agrégats glissants et la détection d'anomalies via Apache Spark, le stockage idempotent dans MongoDB, l'orchestration batch quotidienne via Apache Airflow et l'exposition via une API REST FastAPI.

---

## 1. Architecture Cible et Flux de Données

```text
[service-producer : 10 capteurs x 3 grandeurs (500 ms)]
        │  (JSON, clé = capteur_id)
        ▼
[service-kafka : Topic iot.mesures (6 partitions, mode KRaft)]
        │
        ▼
[service-spark : Spark Structured Streaming] ──► Volume persistant (/checkpoints)
        │  (Fenêtres glissantes 30s / pas 10s, watermark 1 min)
        ├──► Mesures brutes, Agrégats (upsert), Alertes, DLQ ──► [service-db : MongoDB 7.0]
        │                                                               │
        │                                           ┌───────────────────┴───────────────────┐
        │                                           ▼                                       ▼
        │                                  [service-api : FastAPI]                 [service-airflow : DAG Batch]
        │                                  (http://localhost:3001)                 (http://localhost:8080)
        │                                                                                   │
        │                                                                                   ▼
        │                                                                        [Data Lake Local Parquet]
        │                                                                        (data-lake/date=YYYY-MM-DD)




```

---

## 2. Installation, Lancement et Démonstrations

### Prérequis et configuration
```bash
git clone [https://github.com/soniablr51/iot-platform.git](https://github.com/soniablr51/iot-platform.git)
cd iot-platform
cp .env.example .env
```

### Démarrage de la stack complète
```bash
docker compose up -d --build
docker compose ps
```

### URLs d'accès et tests API
* **API REST (Swagger UI) :** `http://localhost:3001/docs`
* **Airflow Web UI :** `http://localhost:8080` (`admin` / `admin`)
* **Consultations REST :**
  ```bash
  curl http://localhost:3001/api/capteurs
  curl http://localhost:3001/api/capteurs/capteur-1/agregats
  curl http://localhost:3001/api/alertes?statut=active
  curl http://localhost:3001/api/consolidations
  ```

### Exécution des cas limites (Watermark, Doublons, DLQ)
```bash
python tests/inject_edge_cases.py
```

### Backfill Airflow sur 3 jours
```bash
docker compose exec service-airflow airflow dags backfill -s 2026-11-26 -e 2026-11-28 iot_consolidation_quotidienne
```

---

## 3. Note de Décision d'Architecture (ADR)

| Composant | Décision retenue | Justification & Compromis |
| :--- | :--- | :--- |
| **Broker de messages** | Apache Kafka (mode KRaft, 6 partitions) | Garantit l'ordre strict des messages par clé `capteur_id` au sein d'une partition, indispensable pour des fenêtres glissantes exactes lors du scaling horizontal. Le mode KRaft élimine ZooKeeper, réduisant l'empreinte mémoire et la complexité opérationnelle. |
| **Traitement Streaming** | Spark Structured Streaming | Support natif du temps événementiel (`event_time`), des watermarks pour gérer les retards réseau et du checkpointing sur disque pour la reprise après crash. Compromis : latence micro-batch (quelques secondes) supérieure à Apache Flink, mais intégration PySpark unifiée. |
| **Stockage Opérationnel** | MongoDB 7.0 | Schéma flexible adapté aux documents JSON IoT, support natif des opérations `upsert` pour garantir l'idempotence des écritures et indexation composée performante. |
| **Orchestration Batch** | Apache Airflow 2.9 | Permet de planifier la consolidation quotidienne, d'imposer des contrôles qualité bloquants avant export et d'exécuter des rattrapages historiques (`backfill`) idempotents. |
| **Format Analytique** | Apache Parquet partitionné par date | Format colonnaire compressé offrant un gain d'espace majeur et un filtrage rapide par partition (`date=YYYY-MM-DD`) pour les outils BI/SQL. |

---

## 4. Réponses aux Questions d'Architecture

### 4.1. Docker : `service_healthy` et résilience réseau en cours d'exécution
* **Pourquoi `condition: service_healthy` est indispensable :** Un `depends_on` classique n'attend que le démarrage du processus du conteneur, pas que le service soit prêt à accepter des connexions. Or, Kafka met plusieurs secondes à élire son contrôleur KRaft et MongoDB à initialiser ses sockets. Sans `service_healthy`, `service-producer` et `service-spark` échoueraient immédiatement au démarrage avec une erreur `ConnectionRefused`.
* **Stratégie de reconnexion en cours de vie :** Le healthcheck ne protège que le démarrage. En cours d'exécution, si le réseau coupe :
  * *Côté Producteur Kafka :* Configuration de `retries` élevés, `acks='all'` et backoff exponentiel dans le client Kafka pour mettre les messages en tampon mémoire le temps de la reconnexion.
  * *Côté Spark & MongoDB :* Spark relance automatiquement les micro-batches en échec à partir du dernier offset validé dans `CHECKPOINT_DIR`, tandis que `pymongo` gère nativement un pool de reconnexion automatique (`serverSelectionTimeoutMS`).

### 4.2. Kafka : Partitionnement par `capteur_id` et gestion du temps (`event_time`)
* **Pourquoi publier avec `key=capteur_id` :** Kafka hache la clé pour router tous les messages d'un même capteur vers **une unique partition**, préservant leur ordre chronologique. Sans clé (partitionnement *round-robin*), deux instances Spark lisant des partitions différentes recevraient chacune une moitié des mesures d'un même capteur : chacune calculerait alors des fenêtres glissantes partielles et fausses (moyenne et écart-type biaisés), et deux instances tenteraient d'écrire simultanément le même agrégat dans MongoDB.
* **Les trois notions de temps :**
  1. **`event_time` (temps événementiel) :** Horodatage généré par le capteur au moment réel de la mesure physique.
  2. **Temps d'ingestion Kafka (`LogAppendTime`) :** Moment où le broker écrit le message dans son journal.
  3. **Temps de traitement Spark (`processing_time`) :** Moment où le worker Spark exécute le calcul.
  * **Base du fenêtrage :** On utilise impérativement **`event_time`** car en environnement IoT, le réseau introduit des latences variables. Fenêtrer sur le temps de traitement fausserait l'analyse physique en regroupant ensemble des mesures prises à des instants différents.

### 4.3. Spark : Passage à l'échelle (`--scale service-spark=2`)
* Lorsque l'on lance deux instances de `service-spark` au sein du même `consumer group` Kafka, Kafka répartit automatiquement les **6 partitions** entre les 2 consommateurs (3 partitions chacun).
* Comme la clé `capteur_id` garantit que l'intégralité des données d'un capteur donné se trouve dans une seule partition, chaque instance Spark détient 100 % de l'historique des capteurs qui lui sont attribués : **aucun état n'a besoin d'être partagé entre les workers** et les agrégats restent mathématiquement exacts.
* Avec une **clé aléatoire**, les données d'un même capteur seraient éclatées sur les 6 partitions et traitées par les deux instances en parallèle, produisant des agrégats incomplets et des conflits d'écriture lors de l'upsert.

### 4.4. Airflow : Divergence entre moyenne Batch quotidienne et moyenne Streaming (30 s)
Sur une même journée, la moyenne issue du DAG batch et la moyenne des fenêtres de 30 secondes divergent pour trois raisons :
1. **Événements tardifs au-delà du watermark :** Le streaming rejette les mesures arrivant avec plus de 1 minute de retard, alors que le batch quotidien les intègre toutes depuis la collection brute MongoDB.
2. **Fenêtres à cheval sur minuit :** Une fenêtre glissante `[23:59:40 - 00:00:10]` mélange des données de la veille et du lendemain.
3. **Pondération statistique (moyenne de moyennes) :** Une fenêtre contenant 2 mesures pèse autant qu'une fenêtre en contenant 60 si l'on fait la moyenne simple des fenêtres, alors que le batch calcule la vraie moyenne pondérée sur l'ensemble des points bruts.
* **Source de vérité réglementaire :** On retient **la consolidation batch Airflow** comme source de vérité officielle, car elle est exhaustive (sans perte liée au watermark), exacte mathématiquement et reproductible.

### 4.5. MongoDB : Index composé `{capteur_id: 1, type: 1, fenetre_debut: -1}`
* **Pourquoi un index composé plutôt que trois index séparés :** MongoDB ne peut généralement utiliser qu'un seul index par requête (hors *index intersection* coûteux). Un index composé permet de filtrer et de trier en une seule lecture d'arbre B-Tree.
* **Requête optimisée :** Il optimise directement l'endpoint `GET /api/capteurs/{id}/agregats?type=...` qui filtre par égalité sur `capteur_id` puis `type` (respectant la **règle du préfixe** de gauche à droite) et trie les résultats par date décroissante (`fenetre_debut: -1`) sans tri en mémoire (*blocking sort*), tout en garantissant l'unicité de l'upsert.
