"""Order API with SQLite storage and Kafka events."""
import json
import logging
import os
import sqlite3
import uuid
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from kafka import KafkaProducer

TOPIC = os.getenv("KAFKA_TOPIC", "order-created")
DB_PATH = os.getenv("ORDER_DB", "infrastructure/.runtime/orders.db")
MAX_BODY = 65536

def validate(payload):
    if not isinstance(payload, dict):
        return "Request must be a JSON object"
    if set(payload) != {"customerName", "product", "quantity", "unitPrice"}:
        return "Expected customerName, product, quantity and unitPrice only"
    for field in ("customerName", "product"):
        if not isinstance(payload[field], str) or not payload[field].strip() or len(payload[field]) > 200:
            return f"{field} must be a nonempty string of at most 200 characters"
    if type(payload["quantity"]) is not int or not 1 <= payload["quantity"] <= 10000:
        return "quantity must be an integer between 1 and 10000"
    # Store prices as integers to avoid rounding errors.
    if type(payload["unitPrice"]) is not int or not 1 <= payload["unitPrice"] <= 100000000:
        return "unitPrice must be an integer between 1 and 100000000 (minor currency units)"
    return None

@contextmanager
def connect():
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as db:
        with db:
            yield db

class Handler(BaseHTTPRequestHandler):
    def respond(self, status, body):
        raw = json.dumps(body, allow_nan=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/health":
            return self.respond(200, {"status": "ready"})
        with connect() as db:
            if self.path == "/orders":
                rows = db.execute("SELECT body FROM orders ORDER BY rowid").fetchall()
                return self.respond(200, [json.loads(row[0]) for row in rows])
            if self.path.startswith("/orders/"):
                order_id = self.path[len("/orders/"):]
                row = db.execute("SELECT body FROM orders WHERE id = ?", (order_id,)).fetchone()
                return self.respond(200, json.loads(row[0])) if row else self.respond(404, {"error": "Order not found"})
        self.respond(404, {"error": "Route not found"})

    def do_POST(self):
        if self.path != "/orders":
            return self.respond(404, {"error": "Route not found"})
        if self.headers.get_content_type() != "application/json":
            return self.respond(415, {"error": "Content-Type must be application/json"})
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= MAX_BODY:
                return self.respond(400, {"error": "Body must contain 1 to 65536 bytes"})
            payload = json.loads(self.rfile.read(length))
        except (ValueError, UnicodeDecodeError):
            return self.respond(400, {"error": "Malformed JSON"})
        error = validate(payload)
        if error:
            return self.respond(400, {"error": error})
        order = dict(payload, id=str(uuid.uuid4()), status="CREATED",
                     total=payload["quantity"] * payload["unitPrice"],
                     createdAt=datetime.now(timezone.utc).isoformat())
        event = {"eventType": "ORDER_CREATED", "orderId": order["id"], "order": order}
        # shortcut: SQLite and Kafka are not atomic; use a transactional outbox for production crash recovery.
        try:
            with connect() as db:
                db.execute("INSERT INTO orders(id, body) VALUES (?, ?)", (order["id"], json.dumps(order)))
                self.server.producer.send(TOPIC, key=order["id"], value=event).get(timeout=10)
        except Exception:
            logging.exception("Order creation failed")
            return self.respond(503, {"error": "Order storage or event publishing unavailable"})
        self.respond(201, order)

    def log_message(self, fmt, *args):
        logging.info(fmt, *args)

def main():
    logging.basicConfig(level=logging.INFO)
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    with connect() as db:
        db.execute("CREATE TABLE IF NOT EXISTS orders(id TEXT PRIMARY KEY, body TEXT NOT NULL)")
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        key_serializer=lambda value: value.encode(),
        value_serializer=lambda value: json.dumps(value, allow_nan=False).encode(),
        acks="all", retries=0, max_block_ms=10000, request_timeout_ms=10000,
        api_version_auto_timeout_ms=10000,
    )
    server = ThreadingHTTPServer((os.getenv("API_HOST", "127.0.0.1"), int(os.getenv("API_PORT", "8080"))), Handler)
    server.producer = producer
    try:
        server.serve_forever()
    finally:
        server.server_close()
        producer.close(timeout=5)

if __name__ == "__main__":
    main()
