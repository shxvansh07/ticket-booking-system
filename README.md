<img src="docs/cover.png" width="100%" alt="Concurrency-Safe Ticket Booking">

# Concurrency-Safe Ticket Booking

**200 simulated users competed for one seat. One booking was confirmed.** This project tests seat allocation under contention through a FastAPI service, a live seat map and a Redis waiting room.

[Run locally](#run-locally) · [Stress test](#stress-test) · [Design write-up](https://shxvansh07.github.io/blog/one-seat.html)

## How a booking works

| Step | Mechanism | What it protects |
| --- | --- | --- |
| Admit | [Redis queue](backend/queue_manager.py) | A sorted set orders arrivals for high-demand events. Expiring admission limits how many users can request seats at once. |
| Hold | [PostgreSQL transactions](backend/db.py) | `FOR UPDATE SKIP LOCKED` lets a competing request skip a seat another transaction has locked. |
| Confirm | [Schema](db/schema.sql) | A row lock serializes confirmation. A unique seat constraint prevents duplicate bookings, and idempotency keys handle retries. |
| Display | [Web client](web/index.html) | WebSocket updates refresh the seat map. PostgreSQL holds the final booking record. |

## Stress test

These are recorded runs of the [async test harness](stress_test/concurrency_test.py). They measure booking correctness under contention. They do not establish a throughput or latency guarantee.

| Scenario | Concurrent users | Seats held | Bookings confirmed | Result |
|---|---|---|---|---|
| Direct booking (no queue) | 50 | 1 | 1 | ✅ zero double-booking |
| Through the virtual queue, high-demand event | 200 | 1 | 1 | ✅ zero double-booking, queue gate held |


## Run locally

Start with Python, PostgreSQL and Redis installed. Use a local PostgreSQL role that can create a database and connect through the default socket. The API expects Redis on `localhost:6379`.

> [!WARNING]
> Use a disposable `ticketbooking` database. [The seed script](db/seed.py) truncates existing bookings, seat logs, seats and events.

**1. Prepare the database and start the API** from the repository root with Redis running.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r db/requirements.txt -r backend/requirements.txt -r stress_test/requirements.txt
createdb ticketbooking
psql -v ON_ERROR_STOP=1 ticketbooking -f db/schema.sql
python db/seed.py
cd backend
python -m uvicorn app:app --port 8000
```

**2. Serve the client** from the repository root in a second terminal.

```bash
python3 -m http.server 8080 --bind 127.0.0.1 --directory web
```

Open [event 1 with queue admission](http://127.0.0.1:8080/index.html?event_id=1) or [event 2 for direct booking](http://127.0.0.1:8080/index.html?event_id=2).

**3. Race for one available seat.** In another terminal at the root, use the same Python environment. The test creates a real booking in the local database.

```bash
source .venv/bin/activate
seat=$(psql -At ticketbooking -c "SELECT id FROM seats WHERE event_id=1 AND status='available' ORDER BY id LIMIT 1")
python stress_test/concurrency_test.py --base-url http://127.0.0.1:8000 --seat-id "$seat" --event-id 1 --n 200 --high-demand
psql ticketbooking -c "SELECT count(*) FROM bookings WHERE seat_id=$seat"
```

The expected count is **1**. For a direct test, select a fresh seat from event 2, use `--event-id 2 --n 50` and omit `--high-demand`.

## Background

I rebuilt a six-person MySQL/JDBC lab project independently using PostgreSQL, asyncpg and Redis. [Engineering notes](STUDY-AND-INTERVIEW-PREP.md) cover the design decisions.
