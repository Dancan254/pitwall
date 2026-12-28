[![Pitwall. An F1 telemetry platform. 211,000 events a second, and every claim measured.](docs/images/banner.png)](#run-it)

<div align="center">

**A Formula 1 telemetry platform, from the car to the engineers’ screens.**<br>
Built with Kafka, TimescaleDB and Spring Boot 4. Every number below was measured on one development machine.

### [Run it with one command →](#run-it)

[Numbers](#the-numbers) · [How it works](#how-it-works) · [What it teaches](#the-five-things-it-demonstrates) · [Services](docs/services.md)

</div>

A Formula 1 car measures far more than its radio link can carry. Pitwall models the whole trip: off the car, through a log, into a time-series store, and onto the screens.

Take away the racing and it's one of the most common hard problems in backend work, **taking in a flood of measurements without losing any**. Vehicle fleets, video quality and GPU monitoring all look like this.

## The numbers

| | Measured |
|---|---|
| Generator throughput | **211,000 events/sec** to Kafka, zero failures |
| Naive path, same load | **0–1,441 events/sec**, a 221x collapse |
| Wire format | **57 vs 136 bytes/event** serialized (2.38x), **36 vs 54** on the broker after lz4 (1.50x) |
| Duplicate replay | 2,000 duplicates → **0 stored**, counted instead |
| Late data past the grace period | **295,410 records** silently dropped from aggregates |
| Historical query, 12M rows | **2,544 ms** raw Postgres → **21 ms** continuous aggregate |
| Compression | **2,510 MB → 96 MB** (26.2x) |
| Sustained pipeline | 3,892 produced/s, 3,880 written/s, **lag 0** |

The [service pages](docs/services.md) explain how each one was measured.

## How it works

![The car service sends telemetry to Kafka. The garage service reads it in batches and writes to TimescaleDB safely on retry. The pit wall service reads history from TimescaleDB and live rollups and alerts from Kafka, and feeds the dashboard over SSE.](docs/images/architecture.png)

| Service | Port | What it does |
|---|---|---|
| [`pitwall-source`](pitwall-source/README.md) | 8081 | The car: makes telemetry, and breaks on demand |
| [`pitwall-stream-processor`](pitwall-stream-processor/README.md) | 8082 | The garage: stores it and rolls it up |
| [`pitwall-serving`](pitwall-serving/README.md) | 8083 | The pit wall: live feed, query API and dashboard |
| [`observability`](observability/README.md) | 3000 | Grafana, with metrics, traces and logs |

[Every service in detail](docs/services.md) · [Architecture and decisions](pitwall-architecture.md) · [Roadmap](pitwall-roadmap.md)

## Run it

You need JDK 25, Docker running, and about 5 GB of disk for the first download.

```bash
./scripts/pitwall.sh start
```

It starts everything in the right order and waits for each part to be healthy. The first run takes a while, and later ones take under a minute. Then open:

- **Dashboard:** http://localhost:8083
- **Grafana:** http://localhost:3000

Now push it:

```bash
./scripts/pitwall.sh restart race      # a full grid, about 232,000 events a second
./scripts/pitwall.sh restart breakit   # past the limit, to watch it fall behind
./scripts/pitwall.sh stop --all        # stop everything
```

`breakit` is meant to fail. The store can take about 5,000 writes a second, so a backlog builds up. Kafka holds it without losing anything.

[All commands, load profiles, faults you can inject, and fixes](docs/running.md)

## The five things it demonstrates

**1. A log in the middle is the whole design.** The `database` sink is still in the repo as a control
group: point the generator straight at Postgres, crank the dial, and throughput collapses 221x. The
interesting part is that *nothing errors*: the connection pool makes the producer queue, so a fast
producer wired to a slow consumer silently becomes as slow as the consumer.

**2. Correctness under retry is a design property.** Replay a dropout and 2,000 duplicate readings
land in the store. Keying every write on natural identity `(car_id, sensor_id, event_time)` with
`on conflict do nothing` turns a redelivery into a no-op. At-least-once plus idempotency gives the
same stored result as exactly-once, without paying for Kafka transactions.

**3. Event time is not arrival time.** Idempotency fixes the raw store and does **nothing** for
aggregates. The same replay dropped 295,410 readings out of closed windows while every integrity
check on the table came back clean. A natural key protects the store; a grace period protects the
windows. Two problems, two fixes.

**4. A hypertable is not a speed-up.** Converting to TimescaleDB and changing nothing made the
analytics query *1.7x slower*, because no time predicate means no chunk exclusion. The 100x came from
continuous aggregates: compute once on write, read many times. Partitioning buys compression and
retention; pre-aggregation buys speed.

**5. A pipeline you cannot observe is one you cannot trust.** Consumer lag is the heartbeat. The
Grafana dashboard shows it fall off a cliff to zero and stay flat while throughput holds, and shows
it climb without bound the moment the source outruns the consumer's write ceiling. Metrics and traces
leave every service over OTLP into a single `grafana/otel-lgtm` container; there is no scrape config
and no custom observability code.

## The F1 part

The simulator follows published figures: about 300 sensors on a car, sampled between 1 and 1,000 times a second, over a radio link that only sends one way. Tunnels drop the signal, so the car replays what it missed. That's why losing and replaying data is a feature here, not an error.

[The research and its sources](docs/how-f1-transmits-telemetry.md)

## What this is not

- Not a production UI. The serving layer proves the data is live; it is not a product.
- No multi-region replication or DR, no auth, tenancy, or billing.
- No exactly-once via Kafka transactions. This is deliberately at-least-once plus idempotency, and the
  README of the processor explains why that is sufficient.
- No Schema Registry yet. Protobuf is on the wire; enforced schema evolution is the next step.

## Who made this

**Ian Dancan** ([@your_javaguy](https://www.youtube.com/@your_javaguy)), a backend engineer in Nairobi who teaches Java and Spring Boot.
