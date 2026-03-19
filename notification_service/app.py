import json
import logging
import threading

from fastapi import FastAPI
from pydantic import BaseModel

from rabbitmq_client import create_connection, setup_exchange_and_queue

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("notification_service")

app = FastAPI(title="Notification Service")


class NotifyRequest(BaseModel):
    message: str


@app.post("/notify")
def notify(payload: NotifyRequest):
    logger.info(payload.message)
    return {"status": "ok", "logged": True}


def consume_notifications():
    connection = create_connection()
    channel = connection.channel()

    setup_exchange_and_queue(channel, "notification_queue", "post_created")

    def callback(ch, method, properties, body):
        try:
            event = json.loads(body.decode("utf-8"))
            username = event["username"]
            logger.info("Новый пост пользователя %s опубликован!", username)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as exc:
            logger.exception("Notification processing failed: %s", exc)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="notification_queue", on_message_callback=callback)
    channel.start_consuming()


@app.on_event("startup")
def startup():
    thread = threading.Thread(target=consume_notifications, daemon=True)
    thread.start()
