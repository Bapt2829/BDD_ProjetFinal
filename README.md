# Bases de Données Relationnelles et NoSQL - Projet final

Pipeline météo : historique Open-Meteo chargé par lots, flux quasi temps réel via Kafka, stockage PostgreSQL et Redis.

## Lancer le projet de zéro

Prérequis : Docker et Docker Compose 2.24 ou plus récent. Aucune clé d'API.

```bash
git clone https://github.com/Bapt2829/BDD_ProjetFinal.git
cd BDD_ProjetFinal
docker compose up --build
```

Tableau de bord Streamlit : **http://localhost:8501**. Il est disponible dès que le batch a chargé l'historique, soit quelques secondes après le démarrage.

Sans fichier `.env`, les valeurs d'exemple de `.env.example` sont utilisées. Pour les modifier : `cp .env.example .env`, puis éditer `.env` (jamais versionné).

Par défaut, `SIMULATION_MODE=true` : tout fonctionne **sans réseau**. Le batch charge l'historique embarqué (`data/fixtures/historique.jsonl`, 31 jours réels pour 5 villes) et le producteur rejoue ces mesures à la suite de l'historique, une heure de données toutes les 2 secondes, en injectant régulièrement des messages invalides.

Avec `SIMULATION_MODE=false`, le batch interroge l'API historique et le producteur interroge l'API en continu toutes les 15 minutes. Les mesures simulées étant datées après l'historique embarqué, repartir d'une base vide en changeant de mode : `docker compose down -v`.

Vérifications utiles :

```bash
# Relancer le batch : aucune ligne en double, reprise au dernier horodatage chargé
docker compose run --rm batch
# Messages invalides dans le topic de rejets
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic meteo.rejets --from-beginning
# Données PostgreSQL et indicateurs Redis
docker compose exec postgres psql -U meteo -d meteo -c "SELECT source, count(*) FROM mesures_meteo GROUP BY source"
docker compose exec redis redis-cli HGETALL meteo:stats
# Couche brute (une ligne JSON par ville et par exécution du batch)
docker compose run --rm --no-deps batch ls data/raw
# Tests
pip install pytest && pytest
```

## Architecture

```
Open-Meteo (archive) -> batch -> couche brute JSONL (volume raw) -> nettoyage -> PostgreSQL (+ table rejets)
Open-Meteo (current) -> producteur -> Kafka meteo.mesures (clé ville_id, 3 partitions) -> consommateur -> PostgreSQL + Redis
                                                       messages invalides -> Kafka meteo.rejets + table rejets
PostgreSQL (historique) + Redis (valeurs du moment) -> Streamlit (http://localhost:8501)
```

| Service | Rôle |
|---|---|
| `postgres` | Tables créées par `sql/init.sql` (villes pré-remplies) |
| `redis` | Indicateurs récents |
| `kafka`, `kafka-init` | Broker KRaft et création des topics `meteo.mesures` et `meteo.rejets` |
| `batch` | `pipeline/batch.py` : chargement par lots, s'exécute une fois puis s'arrête |
| `producer` | `pipeline/producer.py` : publication des mesures dans Kafka |
| `consumer` | `pipeline/consumer.py` : écriture PostgreSQL et Redis, rejets |
| `streamlit` | `app/dashboard.py` : tableau de bord, port 8501 |

## Cadrage

### API choisie

Nous utilisons Open-Meteo, une API publique documentée, gratuite pour un usage non commercial et sans clé d'API. Elle fournit des données météorologiques par coordonnées géographiques, sans données personnelles.

### Liens
Dépôt GitHub : https://github.com/open-meteo/open-meteo
API météo (flux, paramètre `current`) : https://api.open-meteo.com/v1/forecast
API historique (lots, paramètre `hourly`) : https://archive-api.open-meteo.com/v1/archive

### Variables retenues
Nous avons choisi de récupérer les variables météorologiques suivantes :
| Variable | Description | Unité |
|---|---|---|
| temperature_2m | Température de l'air à 2 mètres | °C |
| relative_humidity_2m | Humidité relative | % |
| precipitation | Quantité de précipitations | mm |
| wind_speed_10m | Vitesse du vent à 10 mètres | km/h |

Les données sont collectées pour 5 villes françaises (Lille, Paris, Lyon, Marseille, Bordeaux), identifiées par leurs coordonnées géographiques. Les unités sont demandées explicitement (`wind_speed_unit=kmh`) et vérifiées à chaque réponse : une unité inattendue arrête le traitement plutôt que de charger des valeurs fausses. Les dates sont demandées en UTC (`timezone=GMT`) et stockées en `TIMESTAMPTZ`.

### Fréquence de mise à jour
Open-Meteo fournit des données météorologiques avec une résolution de 15 minutes. La fréquence réelle d'actualisation dépend du modèle météorologique utilisé. Les modèles sont généralement actualisés toutes les quelques heures. Le producteur interroge donc l'API toutes les 15 minutes (`POLL_INTERVAL_SECONDS=900`). L'historique est horaire.

### Limites de débit
L'API Open-Meteo est accessible gratuitement pour un usage non commercial, sans clé API. La limite documentée pour l'offre gratuite est de 10 000 appels API par jour (et 5 000 par heure, 600 par minute). Notre usage : 5 appels par cycle de 15 minutes, soit 480 par jour. En cas de réponse 429, 500, 502, 503 ou 504, le client réessaie jusqu'à 5 fois avec une attente exponentielle (en respectant `Retry-After`), et chaque requête a un délai maximal de 10 secondes.

### Clé naturelle d'une mesure
Une localisation est identifiée par un `ville_id` associé à des coordonnées fixes. Une mesure correspond à une ville à un instant UTC.
La clé naturelle est donc **(ville_id, horodatage)**. C'est la clé primaire de `mesures_meteo`. La colonne `source` (`historique` ou `flux`) indique seulement l'origine de la ligne.

### Modélisation PostgreSQL
Nous avons choisi trois tables :
- `villes` : informations sur les localisations surveillées.
- `mesures_meteo` : stockage des mesures météorologiques.
- `rejets` : conservation des données invalides, avec la raison du rejet.

```sql
CREATE TABLE villes (
    id SERIAL PRIMARY KEY,
    nom VARCHAR(100) NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,

    CONSTRAINT chk_latitude CHECK (latitude BETWEEN -90 AND 90),
    CONSTRAINT chk_longitude CHECK (longitude BETWEEN -180 AND 180),
    CONSTRAINT uq_coordonnees UNIQUE (latitude, longitude)
);

CREATE TABLE mesures_meteo (
    ville_id INTEGER NOT NULL,
    horodatage TIMESTAMPTZ NOT NULL,

    temperature DOUBLE PRECISION NOT NULL,
    humidite DOUBLE PRECISION NOT NULL,
    precipitation DOUBLE PRECISION NOT NULL,
    vitesse_vent DOUBLE PRECISION NOT NULL,

    source VARCHAR(20) NOT NULL,
    date_insertion TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_mesures PRIMARY KEY (ville_id, horodatage),
    CONSTRAINT fk_ville FOREIGN KEY (ville_id) REFERENCES villes(id),
    CONSTRAINT chk_humidite CHECK (humidite BETWEEN 0 AND 100),
    CONSTRAINT chk_precipitation CHECK (precipitation >= 0),
    CONSTRAINT chk_vitesse_vent CHECK (vitesse_vent >= 0),
    CONSTRAINT chk_temperature CHECK (temperature BETWEEN -100 AND 70),
    CONSTRAINT chk_source_mesure CHECK (source IN ('historique', 'flux'))
);

CREATE TABLE rejets (
    id BIGSERIAL PRIMARY KEY,
    donnees JSONB NOT NULL,
    raison TEXT NOT NULL,
    date_rejet TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source VARCHAR(50) NOT NULL,

    CONSTRAINT chk_source CHECK (source IN ('historique', 'kafka'))
);

-- Un même rejet rejoué (relance du batch, message Kafka redélivré) n'est stocké qu'une fois.
CREATE UNIQUE INDEX uq_rejets ON rejets (source, raison, md5(donnees::text));
```

Les valeurs météo sont `NOT NULL` : une mesure incomplète n'est pas chargée mais part dans `rejets` (raison `valeur manquante : ...`). Les bornes vérifiées dans le code (`pipeline/clean.py`) sont les mêmes que les contraintes `CHECK`, pour que les données invalides soient rejetées avec une raison lisible plutôt que de faire échouer l'insertion.

### Choix des structures Redis
Redis sert uniquement aux **indicateurs récents** du tableau de bord.

| Structure | Clé | Contenu / utilité |
|---|---|---|
| Hash | `meteo:latest:<ville_id>` | Dernière mesure du flux pour une ville : nom, horodatage UTC (et `ts` en secondes), température, humidité, précipitations, vent. Un Hash regroupe les champs d'une même mesure sous une clé, lus en une commande (`HGETALL`) et mis à jour en place. |
| Sorted Set | `meteo:ranking:temperature` | Classement des villes : membre = `ville_id`, score = dernière température disponible. Le Sorted Set reste trié à chaque `ZADD` et un membre n'y figure qu'une fois : un doublon remplace le score au lieu de l'ajouter. |
| Hash | `meteo:stats` | Compteurs (`nb_villes`, `nb_mesures`, `nb_mesures_flux`, `nb_rejets`) et date de mise à jour, réécrits en bloc depuis PostgreSQL. |

### Choix de la clé Kafka
Les mesures sont publiées dans le topic `meteo.mesures` (3 partitions) et les messages invalides dans `meteo.rejets`.

`ville_id` est la clé Kafka : les messages d'une même ville vont dans la même partition, ce qui garantit l'ordre chronologique des mesures de chaque ville à la consommation.

## Traitement par lots

`pipeline/batch.py`, pour chaque ville :
1. **Reprise incrémentale** : lit le dernier horodatage `historique` déjà chargé. Au premier lancement, la récupération commence `HISTORY_DAYS` (31) jours en arrière, sinon elle reprend au jour de ce dernier horodatage.
2. **Couche brute** : chaque réponse de l'API est écrite telle quelle dans `data/raw/historique_<date>.jsonl` (volume Docker `raw`), avec la ville, la date de récupération et l'origine.
3. **Nettoyage** (`pipeline/clean.py`) : vérification des unités, conversion des types, dates en UTC ISO 8601, valeurs manquantes et hors bornes rejetées avec leur raison, doublons retirés, heures futures (prévisions) ignorées.
4. **Chargement** en une transaction : `INSERT ... ON CONFLICT (ville_id, horodatage) DO NOTHING` pour les mesures, `ON CONFLICT DO NOTHING` sur l'index `uq_rejets` pour les rejets.

Relancer le batch ne crée donc aucun doublon, ni dans les mesures ni dans les rejets.

## Flux, doublons et reprises après panne

- **Producteur** : requêtes avec délai maximal de 10 s et nouvelles tentatives sur 429 et 5xx. Un échec persistant est journalisé et retenté au cycle suivant, sans arrêter le producteur. Le producteur Kafka est configuré en `acks=all` et `enable.idempotence=true`.
- **Consommateur** : `enable.auto.commit=false`. Pour chaque message : validation, `INSERT ... ON CONFLICT DO NOTHING`, mise à jour Redis, recalcul des compteurs, puis **seulement ensuite** `commit` synchrone de l'offset.
- **Doublons et redélivrance** : si le consommateur tombe entre l'écriture et le commit, Kafka redélivre le message (au moins une fois). Comme `ON CONFLICT` ne protège que PostgreSQL, Redis est protégé ainsi :
  - la dernière valeur et le classement sont mis à jour par un script Lua atomique, uniquement si l'horodatage reçu est plus récent que celui stocké. Un doublon ou un message ancien ne change donc rien ;
  - les compteurs `meteo:stats` sont recalculés depuis PostgreSQL, jamais incrémentés (un `INCR` compterait deux fois un message rejoué).
- **Rejets** : un message invalide (JSON illisible, champ manquant, valeur hors bornes, ville inconnue refusée par la clé étrangère) est enregistré dans la table `rejets` puis publié dans `meteo.rejets` avec la raison, la partition et l'offset d'origine. Le consommateur continue ensuite normalement.
- **Erreurs d'infrastructure** (PostgreSQL ou Redis indisponible) : le consommateur s'arrête sans valider l'offset, Docker le redémarre (`restart: on-failure`) et le message est retraité.

Testé : arrêt brutal du consommateur (`SIGKILL`), redémarrage du producteur (qui rejoue des messages déjà envoyés) et relance du batch. Résultat : aucune ligne en double dans `mesures_meteo` ni dans `rejets`, et une dernière valeur Redis qui ne recule pas.

## Restitution (Streamlit)

`app/dashboard.py`, deux vues accessibles depuis la barre latérale :

| Vue | Source | Contenu |
|---|---|---|
| Historique | PostgreSQL (`mesures_meteo` jointe à `villes`) | Courbe de la variable choisie (température, humidité, précipitations, vent) sur la période choisie, pour une ville ou toutes, filtrable par source (`historique` / `flux`), et tableau des mesures. Par défaut : la dernière semaine de données en base. |
| Valeurs du moment | Redis (`meteo:latest:<ville_id>`, `meteo:ranking:temperature`, `meteo:stats`) | Compteurs, dernière mesure de chaque ville et classement par température, rafraîchis automatiquement toutes les 5 secondes. |

Le code d'accès aux données est séparé de l'affichage : `app/dashboard_pg.py` pour PostgreSQL, `app/dashboard_redis.py` pour Redis. Les deux réutilisent les connexions du pipeline (`pipeline/db.py`, `pipeline/redis_store.py`).

## Répartition du travail

| Membre | Contributions |
|---|---|
| Baptiste Beaudiot | Cadrage : choix de l'API, variables, clé naturelle, modélisation PostgreSQL, structures Redis, clé Kafka. Tests de cohérence (instantané de simulation ≥ 30 jours par ville, bornes de validation identiques aux contraintes `CHECK`). Documentation de la restitution, étiquette `v1.0` |
| Rayane Rousseau | Conteneurisation (`docker-compose.yml`, `Dockerfile`, `.env.example`), traitement par lots et couche brute, producteur (mode réel et simulation), consommateur idempotent, topic et table de rejets, indicateurs Redis, tests `pytest` du nettoyage |
| Samuel Larangé | Tableau de bord Streamlit : vue historique (PostgreSQL), vue des valeurs du moment (Redis) rafraîchie automatiquement, période par défaut calée sur les données, service `streamlit` dans Docker Compose |

L'historique des commits de chaque membre complète ce tableau (`git shortlog -sn`).

## Utilisation des outils d'IA

Un assistant de code a été utilisé pour relire le code et proposer des corrections (robustesse du consommateur, code mort, tableau de bord), structurer la documentation et écrire une partie des tests. Chaque proposition a été relue, testée (stack complète en mode simulation) et comprise par l'équipe avant d'être intégrée.