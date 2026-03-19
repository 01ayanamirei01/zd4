import json
import threading
import uuid
from queue import Empty, Queue

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from rabbitmq_client import create_connection, publish_event, setup_exchange_and_queue

app = FastAPI(title="Post Service")

POSTS = []
pending_requests = {}


class CreatePostRequest(BaseModel):
    user_id: int
    title: str
    content: str


@app.get("/posts")
def list_posts():
    return POSTS


@app.post("/posts", status_code=201)
def create_post(payload: CreatePostRequest):
    request_id = str(uuid.uuid4())
    response_queue = Queue()
    pending_requests[request_id] = response_queue

    connection = create_connection()
    channel = connection.channel()
    channel.exchange_declare(exchange="app.events", exchange_type="direct", durable=True)

    publish_event(
        channel,
        "user_validation",
        {
            "request_id": request_id,
            "user_id": payload.user_id,
            "title": payload.title,
            "content": payload.content,
        },
    )
    connection.close()

    try:
        result = response_queue.get(timeout=10)
    except Empty:
        pending_requests.pop(request_id, None)
        raise HTTPException(status_code=504, detail="Validation timeout")

    pending_requests.pop(request_id, None)

    if result["status"] == "rejected":
        raise HTTPException(status_code=400, detail=result["error"])

    post = {
        "id": len(POSTS) + 1,
        "user_id": result["user_id"],
        "username": result["username"],
        "title": result["title"],
        "content": result["content"],
    }
    POSTS.append(post)
    return post


def consume_post_created():
    connection = create_connection()
    channel = connection.channel()
    setup_exchange_and_queue(channel, "post_created_queue", "post_created")

    def callback(ch, method, properties, body):
        try:
            data = json.loads(body.decode("utf-8"))
            request_id = data["request_id"]
            if request_id in pending_requests:
                pending_requests[request_id].put(
                    {
                        "status": "created",
                        "user_id": data["user_id"],
                        "username": data["username"],
                        "title": data["title"],
                        "content": data["content"],
                    }
                )
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="post_created_queue", on_message_callback=callback)
    channel.start_consuming()


def consume_post_rejected():
    connection = create_connection()
    channel = connection.channel()
    setup_exchange_and_queue(channel, "post_rejected_queue", "post_rejected")

    def callback(ch, method, properties, body):
        try:
            data = json.loads(body.decode("utf-8"))
            request_id = data["request_id"]
            if request_id in pending_requests:
                pending_requests[request_id].put(
                    {
                        "status": "rejected",
                        "error": data["error"],
                    }
                )
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="post_rejected_queue", on_message_callback=callback)
    channel.start_consuming()


@app.on_event("startup")
def startup():
    threading.Thread(target=consume_post_created, daemon=True).start()
    threading.Thread(target=consume_post_rejected, daemon=True).start()
