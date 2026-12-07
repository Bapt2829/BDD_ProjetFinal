from datetime import datetime
import pandas as pd
import psycopg
from psycopg.rows import dict_row

from pipeline.config import env

from app.dashboard_pg import *
from app.dashboard_redis import *


def get_pg_connection():
    return psycopg.connect(
        host=env("POSTGRES_HOST"),
        dbname=env("POSTGRES_DB"),
        user=env("POSTGRES_USER"),
        password=env("POSTGRES_PASSWORD"),
        row_factory=dict_row,
    )


def fetch_villes() -> list[str]:
    query = "SELECT nom FROM villes ORDER BY nom ASC"
    with get_pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            rows = cur.fetchall()
    return [r["nom"] for r in rows if r.get("nom")]


def fetch_mesures_historiques(
    start_dt: datetime,
    end_dt: datetime,
    ville_nom: str | None = None,
    source: str | None = None,
) -> pd.DataFrame:
    query = """
        SELECT
            m.horodatage,
            v.nom AS ville,
            m.temperature,
            m.humidite,
            m.precipitation,
            m.vitesse_vent,
            m.source
        FROM mesures_meteo m
        JOIN villes v ON v.id = m.ville_id
        WHERE m.horodatage >= %s
          AND m.horodatage <= %s
    """
    params: list[object] = [start_dt, end_dt]

    if ville_nom and ville_nom != "Toutes":
        query += " AND v.nom = %s"
        params.append(ville_nom)

    if source and source in ("historique", "flux"):
        query += " AND m.source = %s"
        params.append(source)

    query += " ORDER BY m.horodatage ASC"

    with get_pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall()

    columns = [
        "horodatage",
        "ville",
        "temperature",
        "humidite",
        "precipitation",
        "vitesse_vent",
        "source",
    ]
    if not rows:
        return pd.DataFrame(columns=columns)

    df = pd.DataFrame(rows)
    df["horodatage"] = pd.to_datetime(df["horodatage"], utc=True)
    return df