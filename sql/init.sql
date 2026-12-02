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

INSERT INTO villes (nom, latitude, longitude) VALUES
    ('Lille', 50.6292, 3.0573),
    ('Paris', 48.8566, 2.3522),
    ('Lyon', 45.7640, 4.8357),
    ('Marseille', 43.2965, 5.3698),
    ('Bordeaux', 44.8378, -0.5792);
