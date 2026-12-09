from pipeline import redis_store

STATS_LABELS = {
    "nb_villes": "Villes suivies",
    "nb_mesures": "Mesures totales (PG)",
    "nb_mesures_flux": "Mesures flux",
    "nb_rejets": "Rejets enregistrés",
}


def fetch_live_snapshot() -> dict:
    r = redis_store.connect()

    raw_stats = r.hgetall(redis_store.STATS_KEY)
    metrics = [{"label": label, "value": raw_stats.get(k, "—")} for k, label in STATS_LABELS.items()]

    latest_rows: list[dict] = []
    id_to_nom: dict[str, str] = {}
    for key in sorted(r.scan_iter(match="meteo:latest:*")):
        data = r.hgetall(key)
        ville_id = key.split(":")[-1]
        id_to_nom[ville_id] = data["ville"]
        latest_rows.append({
            "ville": data["ville"],
            "horodatage": data["horodatage"],
            "temperature": data["temperature"],
            "humidite": data["humidite"],
            "precipitation": data["precipitation"],
            "vitesse_vent": data["vitesse_vent"],
        })

    ranking_rows = [
        {"rang": rang, "ville": id_to_nom.get(member, f"Ville #{member}"), "temperature (°C)": score}
        for rang, (member, score) in enumerate(
            r.zrevrange(redis_store.RANKING_KEY, 0, -1, withscores=True), start=1
        )
    ]

    return {"metrics": metrics, "maj": raw_stats.get("maj"), "latest": latest_rows, "ranking": ranking_rows}