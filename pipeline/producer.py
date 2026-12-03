"""Producteur Kafka : publie une mesure par ville, clé = ville_id.

- mode réel : interroge l'API Open-Meteo toutes les POLL_INTERVAL_SECONDS ;
- mode simulation : rejoue l'historique embarqué, sans réseau, une heure de données toutes les
  SIM_INTERVAL_SECONDS, et injecte régulièrement des messages invalides pour le topic de rejets.
"""
import itertools
import json
import logging
import time
from datetime import timedelta

import requests
from confluent_kafka import Producer

from pipeline import api, db
from pipeline.clean import parse_utc, record_from_current, records_from_hourly
from pipeline.config import env, setup_logging, simulation_mode

log = logging.getLogger("producer")


def _on_delivery(err, msg) -> None:
    if err:
        log.error("Échec de livraison (clé %s) : %s", msg.key(), err)


def publish(producer: Producer, topic: str, key: int | str, value: dict | bytes) -> None:
    payload = value if isinstance(value, bytes) else json.dumps(value).encode()
    producer.produce(topic, key=str(key), value=payload, on_delivery=_on_delivery)


def run_live(producer: Producer, topic: str, interval: int) -> None:
    with db.connect() as conn:
        villes = db.villes(conn)
    session = api.session()
    while True:
        for ville in villes:
            try:
                payload = api.fetch(session, api.FORECAST_URL, ville, current=api.VARIABLES)
            except requests.RequestException:
                # API indisponible malgré les nouvelles tentatives : on réessaiera au prochain cycle.
                log.exception("Échec de l'appel API pour %s", ville["nom"])
                continue
            publish(producer, topic, ville["id"], record_from_current(ville["id"], payload))
        producer.flush()
        log.info("Cycle publié pour %d villes, prochain dans %d s", len(villes), interval)
        time.sleep(interval)


def invalid_messages(valid: dict) -> list[dict | bytes]:
    return [
        {**valid, "humidite": 150},
        {**valid, "temperature": None},
        {**valid, "ville_id": 999},
        b'{"ville_id": 1, "horodatage": ',
    ]


def run_simulation(producer: Producer, topic: str, interval: float) -> None:
    series = {ville_id: records_from_hourly(ville_id, payload) for ville_id, payload in api.read_fixture().items()}
    # Le rejeu reprend juste après la fin de l'historique embarqué, avec les valeurs réelles enregistrées.
    start = max(parse_utc(r["horodatage"]) for records in series.values() for r in records) + timedelta(hours=1)
    for tick in itertools.count():
        horodatage = (start + timedelta(hours=tick)).isoformat()
        for ville_id, records in series.items():
            record = {**records[tick % len(records)], "horodatage": horodatage}
            publish(producer, topic, ville_id, record)
        if tick % 10 == 9:
            invalids = invalid_messages(record)
            publish(producer, topic, "invalide", invalids[(tick // 10) % len(invalids)])
        producer.flush()
        log.info("Simulation : mesures du %s publiées", horodatage)
        time.sleep(interval)


def main() -> None:
    setup_logging()
    producer = Producer({"bootstrap.servers": env("KAFKA_BOOTSTRAP_SERVERS"), "acks": "all", "enable.idempotence": True})
    topic = env("KAFKA_TOPIC_MESURES")
    if simulation_mode():
        run_simulation(producer, topic, float(env("SIM_INTERVAL_SECONDS")))
    else:
        run_live(producer, topic, int(env("POLL_INTERVAL_SECONDS")))


if __name__ == "__main__":
    main()
