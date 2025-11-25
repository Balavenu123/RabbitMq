import json
import time
import signal
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, Any, Optional

import pika
import yaml
from utils.logger import get_logger

logger = get_logger("consumer")
CONFIG_PATH = Path("config/rabbitmq_config.yaml")

class ResilientConsumer:
    def __init__(self, cfg: Dict[str, Any], queue_name: str = "worker.queue",
                 prefetch_count: int = 10, workers: int = 4, max_retries: int = 3):
        self.cfg = cfg
        self.queue = queue_name
        self.prefetch = prefetch_count
        self.workers = workers
        self.max_retries = max_retries

        rmq = cfg["rabbitmq"]
        credentials = pika.PlainCredentials(rmq["username"], rmq["password"])
        params = pika.ConnectionParameters(
            host="127.0.0.1",  # FIXED
            port=rmq.get("port", 5672),
            virtual_host=rmq.get("virtual_host", "/"),
            credentials=credentials,
            heartbeat=rmq.get("heartbeat", 60),
            blocked_connection_timeout=rmq.get("blocked_connection_timeout", 30),
        )
        self.params = params
        self.connection = None
        self.channel = None
        self._closing = False

        self._connect()
        self.pool = ThreadPoolExecutor(max_workers=self.workers)

    def _connect(self):
        backoff = 1
        while True:
            try:
                logger.info("Consumer connecting to RabbitMQ...")
                self.connection = pika.BlockingConnection(self.params)
                self.channel = self.connection.channel()
                self._declare_infra()
                self.channel.basic_qos(prefetch_count=self.prefetch)
                return
            except Exception as e:
                logger.exception("Connection failed, retrying in %s seconds", backoff)
                time.sleep(backoff)
                backoff = min(backoff * 2, 30)

    def _declare_infra(self):
        for ex in self.cfg["exchanges"]:
            self.channel.exchange_declare(exchange=ex["name"], exchange_type=ex["type"], durable=True)

        for q in self.cfg.get("queues", []):
            self.channel.queue_declare(queue=q["name"], durable=True)

        qdef = Path("config/queue_definitions.json")
        if qdef.exists():
            data = json.load(qdef.open())
            for b in data.get("bindings", []):
                self.channel.queue_bind(
                    exchange=b["exchange"],
                    queue=b["queue"],
                    routing_key=b.get("routing_key", "")
                )

    def start_consuming(self):
        logger.info(f"Starting consuming on {self.queue} ...")
        for method_frame, properties, body in self._consume_generator():
            self.pool.submit(self._process_and_ack, method_frame, properties, body)

    def _consume_generator(self):
        while not self._closing:
            method_frame, props, body = self.channel.basic_get(queue=self.queue, auto_ack=False)
            if method_frame:
                yield method_frame, props, body
            else:
                time.sleep(0.1)

    def _process_and_ack(self, method_frame, properties, body):
        delivery_tag = method_frame.delivery_tag

        try:
            message = json.loads(body.decode("utf-8"))
        except Exception:
            message = {"raw": body}

        try:
            self.handle_message(message, properties)
            self.channel.basic_ack(delivery_tag=delivery_tag)
            logger.info(f"Message processed and ACKed: {delivery_tag}")
        except Exception as e:
            logger.exception("Processing failed for tag=%s", delivery_tag)
            self.channel.basic_nack(delivery_tag=delivery_tag, requeue=True)

    def handle_message(self, message, properties):
        logger.info(f"Processing message: {message}")
        time.sleep(0.5)

    def close(self):
        self._closing = True
        logger.info("Shutting down consumer...")
        self.pool.shutdown(wait=True)
        if self.channel and not self.channel.is_closed:
            self.channel.close()
        if self.connection and not self.connection.is_closed:
            self.connection.close()

def main():
    cfg = yaml.safe_load(open(CONFIG_PATH))
    consumer = ResilientConsumer(cfg)

    signal.signal(signal.SIGINT, lambda s, f: consumer.close())
    signal.signal(signal.SIGTERM, lambda s, f: consumer.close())

    consumer.start_consuming()

if __name__ == "__main__":
    main()
