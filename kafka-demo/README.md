# Kafka demo: Express + Kafka + Postgres

A small Node.js app for seeing how a Kafka **broker**, **producers** and **consumers** fit together.

```
               HTTP                 Kafka topic "orders" (3 partitions)
  curl ──► Express API ──produce──►  ┌──────────── broker ────────────┐
           (producer)               │ p0: [m0][m1][m2]...            │
                                    │ p1: [m0][m1]...                │
                                    │ p2: [m0][m1][m2][m3]...        │
                                    └────────────────────────────────┘
                                         │                     │
              consumer group "order-processor"     consumer group "email-notifier"
              (consumer-A, consumer-B, ...)        (notifier)
                     │  split partitions                 gets every message too
                     ▼
                 Postgres "orders" table
```

## The pieces

| Piece | File | Role |
|---|---|---|
| **Broker** | `docker-compose.yml` | The Kafka server. Stores messages on disk in topics, split into partitions. It doesn't push anything; consumers pull. |
| **Topic** | `src/setup.js` | `orders`, made with 3 partitions. A partition is an append-only log, and each message in it gets an increasing **offset**. |
| **Producer** | `src/server.js` | Express API. `POST /orders` sends an event to Kafka and returns `202` straight away. It never touches the database. |
| **Consumer group 1** | `src/consumer.js` | Group `order-processor`. Reads orders and writes them to Postgres. Run several copies and Kafka **splits the partitions between them**. |
| **Consumer group 2** | `src/notifier.js` | Group `email-notifier`. A separate group, so it receives **every** message as well (pub/sub). |
| **Postgres** | `src/db.js` | Where processed orders end up. |

## Run it

You need Docker and Node 18+.

```bash
cd kafka-demo
docker compose up -d        # start the Kafka broker and Postgres
npm install
npm run setup               # create topic "orders" (3 partitions) and the table
```

Then open a separate terminal for each of these:

```bash
npm run server                      # terminal 1: Express API / producer on :3000
NAME=consumer-A npm run consumer    # terminal 2
NAME=consumer-B npm run consumer    # terminal 3
npm run notifier                    # terminal 4
```

Send some orders:

```bash
curl -X POST localhost:3000/orders -H 'content-type: application/json' \
  -d '{"userId":"alice","item":"book","amount":12.5}'

curl -X POST localhost:3000/orders/bulk -H 'content-type: application/json' -d '{"count":30}'
```

Look at the results:

```bash
curl localhost:3000/orders   # rows the consumers wrote to Postgres
curl localhost:3000/stats    # which partition / consumer handled what
curl localhost:3000/lag      # per-partition lag (latest offset minus committed offset)
```

## Experiments to try

1. **Partitioning by key.** Send several orders for `alice`. They always land on the **same partition**. Kafka hashes the message key to choose the partition, which is how it keeps one user's events in order.
2. **Consumer groups share the work.** With consumer-A and consumer-B running, each one logs `assigned partitions [...]`. Every partition has exactly one owner inside a group.
3. **Rebalancing.** Press Ctrl+C on consumer-B. consumer-A logs a new assignment and takes over all 3 partitions. Start a 4th consumer and it sits idle, because there are only 3 partitions.
4. **Pub/sub across groups.** The notifier prints every order even though the processors also consumed them. Each group keeps its **own offsets**.
5. **Durability and replay.** Stop all consumers, send 50 orders, then check `/lag` (it's 50). Start a consumer again and it catches up from the last committed offset. Kafka kept the messages while nobody was reading.
6. **At-least-once delivery.** Offsets are committed after a message is processed, so a crash can cause a redelivery. `ON CONFLICT (id) DO NOTHING` makes the insert idempotent, so a duplicate does no harm.

## Reset everything

```bash
docker compose down -v
```
