import json
import os

from kafka import KafkaProducer

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka:9092")

_producer: KafkaProducer | None = None


def get_producer() -> KafkaProducer:
    global _producer
    if _producer is None:
        _producer = KafkaProducer(
            bootstrap_servers=KAFKA_SERVER,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
    return _producer


def enviar_evento_pokemon(tipo_evento: str, dados: dict) -> None:
    """Publica um evento no tópico 'pokemon-events' do Kafka."""
    producer = get_producer()
    mensagem = {"evento": tipo_evento, "dados": dados}
    producer.send("pokemon-events", mensagem)
    producer.flush()
