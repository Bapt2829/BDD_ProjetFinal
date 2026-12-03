"""Indicateurs Redis, mis à jour de façon idempotente (rejouer un message ne change rien)."""
from datetime import UTC, datetime

import redis

from pipeline.config import env

RANKING_KEY = "meteo:ranking:temperature"
STATS_KEY = "meteo:stats"

# Atomique : la dernière valeur et le classement ne bougent que si la mesure est plus récente
# que celle déjà stockée. Un doublon ou un message ancien redélivré est ignoré.
_UPDATE_LATEST = """
local current = redis.call('HGET', KEYS[1], 'ts')
if current and tonumber(current) >= tonumber(ARGV[1]) then return 0 end
redis.call('HSET', KEYS[1], 'ts', ARGV[1], 'horodatage', ARGV[2], 'ville', ARGV[3],
           'temperature', ARGV[4], 'humidite', ARGV[5], 'precipitation', ARGV[6], 'vitesse_vent', ARGV[7])
redis.call('ZADD', KEYS[2], ARGV[4], ARGV[8])
return 1
"""


def connect() -> redis.Redis:
    return redis.Redis(host=env("REDIS_HOST"), decode_responses=True)


def update_latest(r: redis.Redis, row: dict, ville_nom: str) -> bool:
    return bool(
        r.eval(
            _UPDATE_LATEST,
            2,
            f"meteo:latest:{row['ville_id']}",
            RANKING_KEY,
            int(row["horodatage"].timestamp()),
            row["horodatage"].isoformat(),
            ville_nom,
            row["temperature"],
            row["humidite"],
            row["precipitation"],
            row["vitesse_vent"],
            row["ville_id"],
        )
    )


def refresh_stats(r: redis.Redis, counts: dict) -> None:
    """Compteurs recalculés depuis PostgreSQL (jamais de INCR, qui compterait deux fois un message rejoué)."""
    r.hset(STATS_KEY, mapping={**counts, "maj": datetime.now(UTC).isoformat()})
