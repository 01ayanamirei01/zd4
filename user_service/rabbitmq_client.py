import json
import os
import time
import pika


RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
EXCHANGE_NAME = "app.events"


def create_connection():
    parameters = pika.URLParameters(RABBITMQ_URL)

    for _ in range(20):
        try:
            return pika.BlockingConnection(parameters)
        except Exception:
            time.sleep(2)

    raise RuntimeError("Cannot connect to RabbitMQ")


def setup_exchange_and_queue(channel, queue_name: str, routing_key: str):
    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="direct", durable=True)
    channel.queue_declare(queue=queue_name, durable=True)
    channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name, routing_key=routing_key)


def publish_event(channel, routing_key: str, payload: dict):
    channel.basic_publish(
        exchange=EXCHANGE_NAME,
        routing_key=routing_key,
        body=json.dumps(payload).encode("utf-8"),
        properties=pika.BasicProperties(
            delivery_mode=2,
            content_type="application/json",
        ),
    )
