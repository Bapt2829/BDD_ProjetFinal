"""Chargement par lots : historique Open-Meteo -> couche brute JSONL -> nettoyage -> PostgreSQL.

Idempotent (ON CONFLICT DO NOTHING) et incrémental (reprise au dernier horodatage chargé par ville).
En mode simulation, lit l'instantané data/fixtures/historique.jsonl au lieu d'appeler l'API.
"""
import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pipeline import api, db, redis_store
from pipeline.clean import clean_batch, records_from_hourly
from pipeline.config import env, setup_logging, simulation_mode

log = logging.getLogger("batch")
RAW_DIR = Path("data/raw")


def main() -> None:
    setup_logging()
    simulation = simulation_mode()
    history_days = int(env("HISTORY_DAYS"))
    now = datetime.now(UTC)
    fixture = api.read_fixture() if simulation else None
    session = api.session()
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    raw_file = RAW_DIR / f"historique_{now:%Y%m%dT%H%M%SZ}.jsonl"

    with db.connect() as conn, raw_file.open("w", encoding="utf-8") as raw:
        for ville in db.villes(conn):
            last = db.last_horodatage(conn, ville["id"], "historique")
            if simulation:
                payload = fixture[ville["id"]]
            else:
                start = last.date() if last else (now - timedelta(days=history_days)).date()
                payload = api.fetch(
                    session, api.ARCHIVE_URL, ville, hourly=api.VARIABLES, start_date=start, end_date=now.date()
                )
            # Couche brute : réponse conservée telle quelle, avant tout nettoyage.
            raw.write(json.dumps({
                "ville_id": ville["id"],
                "ville": ville["nom"],
                "recupere_le": now.isoformat(),
                "origine": "instantane" if simulation else api.ARCHIVE_URL,
                "reponse": payload,
            }, ensure_ascii=False) + "\n")

            rows, rejects = clean_batch(records_from_hourly(ville["id"], payload), after=last, until=now)
            with conn.transaction():
                inserted = db.insert_mesures(conn, rows, "historique")
                for record, reason in rejects:
                    db.insert_rejet(conn, record, reason, "historique")
            log.info(
                "%s : %d mesures retenues, %d insérées, %d doublons ignorés, %d rejets (reprise après %s)",
                ville["nom"], len(rows), inserted, len(rows) - inserted, len(rejects), last,
            )
        redis_store.refresh_stats(redis_store.connect(), db.stats(conn))
    log.info("Couche brute écrite dans %s", raw_file)


if __name__ == "__main__":
    main()
