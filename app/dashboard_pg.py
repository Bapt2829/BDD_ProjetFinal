from datetime import datetime

import pandas as pd

from pipeline import db

COLUMNS = ["horodatage", "ville", "temperature", "humidite", "precipitation", "vitesse_vent", "source"]


def fetch_villes() -> list[str]:
    with db.connect() as conn:
        return sorted(v["nom"] for v in db.villes(conn))

def fetch_periode() -> tuple[datetime | None, datetime | None]:
    """Première et dernière mesure en base (None, None si la base est vide)."""
    with db.connect() as conn:
        row = conn.execute("SELECT min(horodatage) AS debut, max(horodatage) AS fin FROM mesures_meteo").fetchone()
    return row["debut"], row["fin"]

def fetch_mesures_historiques(
    start_dt: datetime,
    end_dt: datetime,
    ville_nom: str | None = None,
    source: str | None = None,
) -> pd.DataFrame:
    query = """
        SELECT m.horodatage, v.nom AS ville, m.temperature, m.humidite,
               m.precipitation, m.vitesse_vent, m.source
        FROM mesures_meteo m
        JOIN villes v ON v.id = m.ville_id
        WHERE m.horodatage BETWEEN %s AND %s
    """
    params: list[object] = [start_dt, end_dt]
    if ville_nom and ville_nom != "Toutes":
        query += " AND v.nom = %s"
        params.append(ville_nom)
    if source in ("historique", "flux"):
        query += " AND m.source = %s"
        params.append(source)
    query += " ORDER BY m.horodatage"

    with db.connect() as conn:
        rows = conn.execute(query, params).fetchall()
    df = pd.DataFrame(rows, columns=COLUMNS)
    df["horodatage"] = pd.to_datetime(df["horodatage"], utc=True)
    return df
