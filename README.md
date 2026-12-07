# Katalon API & Kafka

Order API tests using Katalon Studio, Kafka and SQLite.

Flow: create order → check Kafka event → get order → compare the data.

## Setup

Requires Katalon Studio 11.5, Python 3.12+ and Docker Compose.

```bash
python3 Include/scripts/install-kafka-client.py
docker compose up -d --build
```

- API: `http://localhost:8080`
- Kafka: `localhost:9092`
- Topic: `order-created`

## Run

1. Open `katalon-ifg.prj` in Katalon Studio.
2. Use the `default` profile.
3. Open a suite under **Test Suites** and run with **Web Service**.

Start with **End-to-End Integration**. Other suites cover API producer, API consumer, invalid requests and Kafka consumer. The producer suite also includes an HTTP callback test.

If Kafka classes or profile variables are missing, close and reopen the project after setup.

## API

- `POST /orders` — create an order and publish an event.
- `GET /orders/{id}` — get an order.
- `GET /orders` — list orders.
- `GET /health` — check the API process.

Example order:

```json
{"customerName":"QA","product":"Book","quantity":2,"unitPrice":12500}
```

Prices use integer minor currency units. Orders are stored in SQLite. Tests generate unique order data; invalid payloads are in `Data Files/invalid-orders.json`.

## Checks

```bash
python3 -m venv .venv
.venv/bin/pip install -r infrastructure/requirements.txt
.venv/bin/python -m unittest discover -s infrastructure/tests -v
python3 Include/scripts/verify-project.py
python3 Include/scripts/verify-project.py --live
```

The live check needs the API and Kafka running. It checks integration without running the Katalon suites or generating Katalon reports.

Backend tests, Groovy compilation and the live integration check passed locally. Studio suite execution and Docker Compose startup have not been verified.

Stop the containers with `docker compose down`. Stored data is kept in Docker volumes.

This is a local test setup. SQLite writes and Kafka publishing are not one atomic transaction.
