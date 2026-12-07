"""Transformation des réponses Open-Meteo en mesures et validation (commune au batch et au flux)."""
import math
from datetime import UTC, datetime

# Variable Open-Meteo -> (colonne PostgreSQL, unité attendue)
COLUMNS = {
    "temperature_2m": ("temperature", "°C"),
    "relative_humidity_2m": ("humidite", "%"),
    "precipitation": ("precipitation", "mm"),
    "wind_speed_10m": ("vitesse_vent", "km/h"),
}
INT4_MAX = 2**31 - 1  # ville_id est un INTEGER PostgreSQL
# Bornes identiques aux contraintes CHECK de sql/init.sql
BOUNDS = {
    "temperature": (-100, 70),
    "humidite": (0, 100),
    "precipitation": (0, math.inf),
    "vitesse_vent": (0, math.inf),
}


def parse_utc(value: str) -> datetime:
    """ISO 8601 -> datetime UTC. Une date sans fuseau est en UTC (requêtes faites avec timezone=GMT)."""
    parsed = datetime.fromisoformat(value)
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _check_units(units: dict) -> None:
    for variable, (_, expected) in COLUMNS.items():
        if units.get(variable) != expected:
            raise ValueError(f"Unité inattendue pour {variable} : {units.get(variable)!r} au lieu de {expected!r}")


def records_from_hourly(ville_id: int, payload: dict) -> list[dict]:
    _check_units(payload["hourly_units"])
    hourly = payload["hourly"]
    return [
        {"ville_id": ville_id, "horodatage": time, **{col: hourly[var][i] for var, (col, _) in COLUMNS.items()}}
        for i, time in enumerate(hourly["time"])
    ]


def record_from_current(ville_id: int, payload: dict) -> dict:
    _check_units(payload["current_units"])
    current = payload["current"]
    return {"ville_id": ville_id, "horodatage": current["time"], **{col: current[var] for var, (col, _) in COLUMNS.items()}}


def validate(record) -> tuple[dict | None, str | None]:
    """Retourne (mesure typée, None) si valide, sinon (None, raison du rejet)."""
    if not isinstance(record, dict):
        return None, "message qui n'est pas un objet JSON"
    try:
        row = {"ville_id": int(record["ville_id"])}
        if not 0 < row["ville_id"] <= INT4_MAX:
            raise ValueError
    except (KeyError, TypeError, ValueError, OverflowError):
        return None, "ville_id manquant ou invalide"
    try:
        row["horodatage"] = parse_utc(record["horodatage"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return None, "horodatage manquant ou invalide"
    for column, (low, high) in BOUNDS.items():
        value = record.get(column)
        if value is None:
            return None, f"valeur manquante : {column}"
        try:
            value = float(value)
        except (TypeError, ValueError):
            return None, f"valeur non numérique : {column}"
        if not low <= value <= high:  # NaN échoue aussi à cette comparaison
            return None, f"valeur hors bornes : {column}={value}"
        row[column] = value
    return row, None


def clean_batch(records: list[dict], after: datetime | None, until: datetime) -> tuple[list[dict], list[tuple[dict, str]]]:
    """Valide, retire les doublons, ne garde que l'intervalle ]after, until] (chargement incrémental)."""
    rows, rejects, seen = [], [], set()
    for record in records:
        row, reason = validate(record)
        if reason:
            rejects.append((record, reason))
            continue
        key = (row["ville_id"], row["horodatage"])
        if key in seen or row["horodatage"] > until or (after and row["horodatage"] <= after):
            continue
        seen.add(key)
        rows.append(row)
    return rows, rejects
