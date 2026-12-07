import redis

from pipeline.config import env
from pipeline.redis_store import RANKING_KEY, STATS_KEY

STATS_LABELS = {
    "nb_villes": "Villes suivies",
    "nb_mesures": "Mesures totales (PG)",
    "nb_mesures_flux": "Mesures flux",
    "nb_rejets": "Rejets enregistrés",
}


def get_redis_client() -> redis.Redis:
    return redis.Redis(host=env("REDIS_HOST"), decode_responses=True)


def fetch_live_snapshot() -> dict:
    r = get_redis_client()

    raw_stats = r.hgetall(STATS_KEY) or {}
    maj = raw_stats.get("maj")
    metrics = [
        {"key": k, "label": label, "value": raw_stats.get(k, "0")}
        for k, label in STATS_LABELS.items()
    ]

    latest_rows: list[dict] = []
    id_to_nom: dict[str, str] = {}

    for key in sorted(r.scan_iter(match="meteo:latest:*")):
        data = r.hgetall(key)
        if not data:
            continue
        ville_id = key.split(":")[-1]
        ville_nom = data.get("ville") or f"Ville #{ville_id}"
        id_to_nom[ville_id] = ville_nom
        latest_rows.append({
            "ville": ville_nom,
            "horodatage": data.get("horodatage", ""),
            "temperature": data.get("temperature", ""),
            "humidite": data.get("humidite", ""),
            "precipitation": data.get("precipitation", ""),
            "vitesse_vent": data.get("vitesse_vent", ""),
        })

    ranking_rows: list[dict] = []
    if r.exists(RANKING_KEY):
        for rang, (member, score) in enumerate(
            r.zrevrange(RANKING_KEY, 0, -1, withscores=True), start=1
        ):
            member_str = str(member)
            ranking_rows.append({
                "rang": rang,
                "ville": id_to_nom.get(member_str, f"Ville #{member_str}"),
                "temperature (°C)": score,
            })

    return {
        "metrics": metrics,
        "maj": maj,
        "latest": latest_rows,
        "ranking": ranking_rows,
    }