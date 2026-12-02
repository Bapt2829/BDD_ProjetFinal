from datetime import datetime

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from pipeline.config import env

INSERT_MESURE = """
INSERT INTO mesures_meteo (ville_id, horodatage, temperature, humidite, precipitation, vitesse_vent, source)
VALUES (%(ville_id)s, %(horodatage)s, %(temperature)s, %(humidite)s, %(precipitation)s, %(vitesse_vent)s, %(source)s)
ON CONFLICT (ville_id, horodatage) DO NOTHING
"""
INSERT_REJET = """
INSERT INTO rejets (donnees, raison, source) VALUES (%s, %s, %s)
ON CONFLICT (source, raison, md5(donnees::text)) DO NOTHING
"""


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=env("POSTGRES_HOST"),
        dbname=env("POSTGRES_DB"),
        user=env("POSTGRES_USER"),
        password=env("POSTGRES_PASSWORD"),
        autocommit=True,
        row_factory=dict_row,
    )


def villes(conn: psycopg.Connection) -> list[dict]:
    return conn.execute("SELECT id, nom, latitude, longitude FROM villes ORDER BY id").fetchall()


def last_horodatage(conn: psycopg.Connection, ville_id: int, source: str) -> datetime | None:
    return conn.execute(
        "SELECT max(horodatage) AS m FROM mesures_meteo WHERE ville_id = %s AND source = %s", (ville_id, source)
    ).fetchone()["m"]


def insert_mesures(conn: psycopg.Connection, rows: list[dict], source: str) -> int:
    """Retourne le nombre de lignes réellement insérées (les doublons sont ignorés)."""
    with conn.cursor() as cur:
        cur.executemany(INSERT_MESURE, [{**row, "source": source} for row in rows])
        return cur.rowcount if rows else 0


def insert_rejet(conn: psycopg.Connection, donnees: dict, raison: str, source: str) -> None:
    conn.execute(INSERT_REJET, (Jsonb(donnees), raison, source))


def stats(conn: psycopg.Connection) -> dict:
    return conn.execute(
        """SELECT (SELECT count(*) FROM villes) AS nb_villes,
                  (SELECT count(*) FROM mesures_meteo) AS nb_mesures,
                  (SELECT count(*) FROM mesures_meteo WHERE source = 'flux') AS nb_mesures_flux,
                  (SELECT count(*) FROM rejets) AS nb_rejets"""
    ).fetchone()
