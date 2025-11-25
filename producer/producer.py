import json
import time
import pika
from utils.logger import get_logger

logger = get_logger("producer")

CONFIG = {
    "host": "127.0.0.1",
    "port": 5672,
    "username": "guest",
    "password": "guest",
}

credentials = pika.PlainCredentials(CONFIG["username"], CONFIG["password"])
params = pika.ConnectionParameters(
    host=CONFIG["host"],
    port=CONFIG["port"],
    virtual_host="/",
    credentials=credentials,
)

def main():
    logger.info("Connecting to RabbitMQ...")
    connection = pika.BlockingConnection(params)
    channel = connection.channel()

    channel.confirm_delivery()
    logger.info("Publisher confirms enabled.")

    channel.exchange_declare(exchange="events", exchange_type="topic", durable=True)
    channel.exchange_declare(exchange="broadcast", exchange_type="fanout", durable=True)

    for i in range(1):
        msg = {"id": i, "payload": f"Message {i}"}
        body = json.dumps(msg)

        channel.basic_publish(
            exchange="events",
            routing_key="event.test",
            body=body,
            properties=pika.BasicProperties(delivery_mode=2),
            mandatory=True
        )

        logger.info(f"Message {i} published")
        time.sleep(1)

    connection.close()

if __name__ == "__main__":
    main()
