"""Consommateur Kafka : valide, écrit dans PostgreSQL (idempotent), met à jour Redis,
puis valide l'offset. Les messages invalides partent dans le topic de rejets sans arrêter la boucle."""
import json
import logging

import psycopg
from confluent_kafka import Consumer, KafkaException, Producer

from pipeline import db, redis_store
from pipeline.clean import validate
from pipeline.config import env, setup_logging

log = logging.getLogger("consumer")


def reject(conn, rejects_producer: Producer, topic: str, msg, donnees: dict, raison: str) -> None:
    db.insert_rejet(conn, donnees, raison, "kafka")
    rejects_producer.produce(
        topic,
        key=msg.key(),
        value=json.dumps({"raison": raison, "message": donnees, "partition": msg.partition(), "offset": msg.offset()}),
    )
    if rejects_producer.flush(10) > 0:
        raise KafkaException(f"Rejet non publié dans {topic}")
    log.warning("Message rejeté (partition %d, offset %d) : %s", msg.partition(), msg.offset(), raison)


def handle(msg, conn, r, villes: dict, rejects_producer: Producer, rejects_topic: str) -> None:
    text = msg.value().decode("utf-8", errors="replace")
    try:
        record = json.loads(text)
    except json.JSONDecodeError:
        return reject(conn, rejects_producer, rejects_topic, msg, {"brut": text}, "JSON invalide")

    row, reason = validate(record)
    if reason:
        return reject(conn, rejects_producer, rejects_topic, msg, record if isinstance(record, dict) else {"brut": text}, reason)
    try:
        db.insert_mesures(conn, [row], "flux")
    except (psycopg.IntegrityError, psycopg.DataError) as e:  # ex. ville inconnue (clé étrangère)
        return reject(conn, rejects_producer, rejects_topic, msg, record, f"refusé par PostgreSQL : {e.diag.message_primary}")
    redis_store.update_latest(r, row, villes[row["ville_id"]])


def main() -> None:
    setup_logging()
    bootstrap = env("KAFKA_BOOTSTRAP_SERVERS")
    rejects_topic = env("KAFKA_TOPIC_REJETS")
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": env("KAFKA_GROUP_ID"),
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    rejects_producer = Producer({"bootstrap.servers": bootstrap, "acks": "all"})
    consumer.subscribe([env("KAFKA_TOPIC_MESURES")])
    r = redis_store.connect()
    with db.connect() as conn:
        villes = {v["id"]: v["nom"] for v in db.villes(conn)}
        log.info("En écoute sur %s", env("KAFKA_TOPIC_MESURES"))
        try:
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().fatal():
                        raise KafkaException(msg.error())
                    log.warning("Erreur Kafka non fatale : %s", msg.error())
                    continue
                handle(msg, conn, r, villes, rejects_producer, rejects_topic)
                redis_store.refresh_stats(r, db.stats(conn))
                # Offset validé seulement après les écritures : un crash avant ce point
                # provoque une redélivrance, absorbée par ON CONFLICT et la garde Redis.
                consumer.commit(message=msg, asynchronous=False)
        finally:
            consumer.close()


if __name__ == "__main__":
    main()
