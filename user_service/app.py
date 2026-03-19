import json
import threading

from fastapi import FastAPI

from rabbitmq_client import create_connection, publish_event, setup_exchange_and_queue

app = FastAPI(title="User Service")

USERS = {
    1: {"id": 1, "username": "alice"},
    2: {"id": 2, "username": "bob"},
}


@app.get("/health")
def health():
    return {"status": "ok"}


def consume_user_validation():
    connection = create_connection()
    channel = connection.channel()

    setup_exchange_and_queue(channel, "user_validation_queue", "user_validation")
    channel.exchange_declare(exchange="app.events", exchange_type="direct", durable=True)

    def callback(ch, method, properties, body):
        try:
            data = json.loads(body.decode("utf-8"))
            request_id = data["request_id"]
            user_id = data["user_id"]
            title = data["title"]
            content = data["content"]

            user = USERS.get(user_id)

            if user:
                publish_event(
                    channel,
                    "post_created",
                    {
                        "request_id": request_id,
                        "user_id": user_id,
                        "username": user["username"],
                        "title": title,
                        "content": content,
                    },
                )
            else:
                publish_event(
                    channel,
                    "post_rejected",
                    {
                        "request_id": request_id,
                        "user_id": user_id,
                        "error": "User does not exist",
                    },
                )

            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="user_validation_queue", on_message_callback=callback)
    channel.start_consuming()


@app.on_event("startup")
def startup():
    threading.Thread(target=consume_user_validation, daemon=True).start()
