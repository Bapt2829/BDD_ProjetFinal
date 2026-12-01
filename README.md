# Bases de Données Relationnelles et NoSQL - Projet final

## Cadrage

### API choisie

Nous utilisons Open-Meteo, une API publique documentée, gratuite pour un usage non commercial et sans clé d'API. Elle fournit des données météorologiques par coordonnées géographiques, sans données personnelles.

### Liens
Dépôt GitHub : https://github.com/open-meteo/open-meteo
API météo : https://api.open-meteo.com/v1/forecast
API historique : https://archive-api.open-meteo.com/v1/archive

### Variables retenues
Nous avons choisi de récupérer les variables météorologiques suivantes :
Variable             | Description                     | Unité
---------------------+---------------------------------+------
temperature_2m       | Température de l'air à 2 mètres | °C
relative_humidity_2m | Humidité relative               | %
precipitation        | Quantité de précipitations      | mm
wind_speed_10m       | Vitesse du vent à 10 mètres     | km/h

Les données seront collectées pour plusieurs villes françaises, identifiées par leurs coordonnées géographiques.

### Fréquence de mise à jour
Open-Meteo fournit des données météorologiques avec une résolution de 15 minutes. La fréquence réelle d'actualisation dépend du modèle météorologique utilisé. Les modèles sont généralement actualisés toutes les quelques heures.

### Limites de débit
L'API Open-Meteo est accessible gratuitement pour un usage non commercial, sans clé API. La limite documentée pour l'offre gratuite est de 10 000 appels API par jour.

### Clé naturelle d'une mesure
Une localisation est identifiée par un ville_id associé à des coordonnées fixes. Pour chaque source, nous retenons une mesure par ville et par heure UTC.
La clé naturelle est donc (ville_id, horodatage, source).

### Modélisation PostgreSQL
Nous avons choisi trois tables :
villes : informations sur les localisations surveillées.
mesures_meteo : stockage des mesures météorologiques.
rejets : conservation des données invalides.

CREATE TABLE villes (
    id SERIAL PRIMARY KEY,
    nom VARCHAR(100) NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,

    CONSTRAINT chk_latitude
        CHECK (latitude BETWEEN -90 AND 90),

    CONSTRAINT chk_longitude
        CHECK (longitude BETWEEN -180 AND 180),

    CONSTRAINT uq_coordonnees
        UNIQUE (latitude, longitude)
);

CREATE TABLE mesures_meteo (
    ville_id INTEGER NOT NULL,
    horodatage TIMESTAMPTZ NOT NULL,

    temperature DOUBLE PRECISION,
    humidite DOUBLE PRECISION,
    precipitation DOUBLE PRECISION,
    vitesse_vent DOUBLE PRECISION,

    date_insertion TIMESTAMPTZ
        NOT NULL DEFAULT NOW(),

    CONSTRAINT pk_mesures
        PRIMARY KEY (ville_id, horodatage),

    CONSTRAINT fk_ville
        FOREIGN KEY (ville_id)
        REFERENCES villes(id),

    CONSTRAINT chk_humidite
        CHECK (humidite BETWEEN 0 AND 100),

    CONSTRAINT chk_precipitation
        CHECK (precipitation >= 0),

    CONSTRAINT chk_vitesse_vent
        CHECK (vitesse_vent >= 0),

    CONSTRAINT chk_temperature
        CHECK (temperature BETWEEN -100 AND 70)
);

CREATE TABLE rejets (
    id BIGSERIAL PRIMARY KEY,

    donnees JSONB NOT NULL,
    raison TEXT NOT NULL,

    date_rejet TIMESTAMPTZ
        NOT NULL DEFAULT NOW(),

    source VARCHAR(50) NOT NULL,

    CONSTRAINT chk_source
        CHECK (source IN ('historique', 'kafka'))
);

### Choix des structures Redis
Redis sert uniquement aux **indicateurs récents** du tableau de bord Streamlit

 Structure     | Clé                       | Contenu / utilité
---------------+---------------------------+------------------------------------------------------------------------------------------------------
 Hash          | meteo:latest:<ville_id>   | Dernière mesure du flux pour une ville : horodatage UTC, température, humidité, précipitations, vent.
 Sorted Set    | meteo:ranking:temperature | Classement des villes : membre = `ville_id`, score = dernière température disponible.

### Choix de la clé Kafka
Pour le transport des données météorologiques, nous utiliserons un topic Kafka nommé :
meteo.mesures

ville_id sera utilisé comme clé Kafka car elle garantit que les messages d'une même ville sont envoyés dans la même partition Kafka, afin de préserver leur ordre de publication lors de la consommation.