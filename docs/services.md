[← Back to the README](../README.md)

# The services

Six Maven modules. Three are bootable Spring Boot 4 applications; three are libraries and config.

| Module | Kind | Port | One line |
|---|---|---|---|
| [`pitwall-commons`](../pitwall-commons) | library | n/a | The shared contract every service agrees on |
| [`pitwall-schema`](../pitwall-schema/README.md) | library | n/a | The Protobuf wire format and its Kafka serdes |
| [`pitwall-source`](../pitwall-source/README.md) | **app** | 8081 | The car: generates telemetry and breaks on demand |
| [`pitwall-stream-processor`](../pitwall-stream-processor/README.md) | **app** | 8082 | The garage: writes it down and rolls it up |
| [`pitwall-serving`](../pitwall-serving/README.md) | **app** | 8083 | The pit wall: live feed, query API, dashboard |
| [`observability/`](../observability/README.md) | config | 3000 | OTLP collection and the Grafana dashboard |

### `pitwall-commons`: the contract

A plain library with **no infrastructure dependencies at all**: no Kafka, no JDBC, no Protobuf. That
constraint is the point: it is what lets the non-web generator and the non-web processor depend on
it without inheriting a web server.

- **`TelemetryEvent`**: `(carId, sensorId, timestamp, value, sequenceNo)`. A Java record. Every
  service speaks this; only `pitwall-schema` knows how it is encoded on the wire.
- **`TelemetryRollup` / `TelemetryAlert`**: the windowed and threshold contracts. They live here
  because both the processor (producer) and serving (consumer) need them.
- **`GlobalExceptionHandler`**: one `@RestControllerAdvice` returning `ProblemDetail` (RFC 9457), so
  all three services fail in the same shape.
- Auto-configuration is **conditional** (`@ConditionalOnWebApplication`, `@ConditionalOnClass`), so a
  service only gets the web pieces if it is actually a web service.

### `pitwall-schema`: the wire format

`telemetry.proto` plus the Kafka serializer, deserializer, and Streams serde. `protoc` is downloaded
by the Maven plugin, so there is nothing to install.

Encoding is deliberately separate from the contract: `TelemetryEvent` stays a plain record in
commons, and this module is the only place that knows about bytes. Flip both services to
`wire-format: json` and the platform still runs; that is how the 2.38x comparison was measured.

Rollups and alerts stay JSON on purpose: they are low-volume and human-readable matters more there.

### `pitwall-source`: the car :8081

The telemetry generator, and the only service with a control plane. `SensorCatalog` carries **40 real
named channels** (speed, engine rpm, brake temperatures, damper travel, MGU-K power), each with
its own unit, range, and sample rate from **1 Hz to 1 kHz**, padded with synthetic channels to whatever
the load dial asks for. Values follow a lap-time simulation rather than random noise, so a brake
temperature actually rises into a corner.

| Piece | What it does |
|---|---|
| `SensorCatalog` / `SignalGenerator` | Per-channel definitions and realistic signal shapes |
| `CarEmitter` | One virtual-thread emitter per car, on that car's own schedule |
| `LoadDial` | Cars × channels × rate scale, changeable at runtime |
| `FaultInjection` | Dropout buffer, replay-with-overlap, burst, anomaly |
| `TelemetryDispatcher` | Routes to one of three sinks |

**Three sinks, and the second one is the whole argument:**

- `kafka`: the real path. 211,000 events/sec, zero failures.
- `database`: the **control group**. One row per event, straight to Postgres. It is not dead code:
  it collapses to 0–1,441 events/sec under the same load, and *nothing errors*; the connection pool
  just makes the producer queue. That is the load story in one flag.
- `logging`: no infrastructure needed; how you run the source with nothing else up.

**Fault injection is a feature, not an error path**, because on a real circuit it is normal: tunnels
and cell handovers drop the link, and the car replays its backlog when it reconnects. Replay
deliberately re-sends the last `overlap-size` events that already arrived, so the downstream consumer
receives genuine duplicates and out-of-order data to cope with.

### `pitwall-stream-processor`: the garage :8082

Two independent pipelines off the same topic.

**1. Ingest → TimescaleDB.** A batch `@KafkaListener` (2,000 records per poll, concurrency 6) hands
each poll to `TelemetryIngestService`, which splits it into 500-row JDBC batches.

- `telemetry_event` is keyed on **natural identity** `(car_id, sensor_id, event_time)`, which is
  the primary key. Writes are `on conflict do nothing`, so an at-least-once redelivery is a no-op instead
  of a double-count. That is exactly-once *storage* without paying for Kafka transactions.
- **Flyway owns the schema**, Hibernate never does. `V1` table → `V2` natural key → `V3` hypertable →
  `V4` continuous aggregates. `V4` cannot run in a transaction, hence its companion `.sql.conf`.
- Sustainable ceiling on a development machine: **~5,000 writes/second** into the compressed
  hypertable. Above that, lag grows. Kafka absorbs it without loss, but the backlog is real, and the
  Grafana dashboard is where you watch it happen.

**2. Kafka Streams → rollups and alerts.** `RollupTopology` computes tumbling 1s and 1m windows per
`(car, sensor)` and publishes to `telemetry.rollups`, plus threshold breaches to `telemetry.alerts`.

- Windows are on **event time, not arrival time**, via a custom `TimestampExtractor`. This is the
  part that idempotency does *not* fix: the same duplicate replay that stored cleanly dropped 295,410
  readings out of already-closed windows.
- The grace period (`pitwall.processor.rollup.grace`) must exceed the longest dropout the source can
  produce, or late data vanishes from the aggregates while the raw table stays perfectly correct.
- Rollups and alerts are **Kafka topics only, never tables**, because TimescaleDB's continuous
  aggregates own historical rollups and a table here would be duplicated work.

### `pitwall-serving`: the pit wall :8083

What the engineers actually look at. Two Kafka consumer groups (rollups and alerts, each with its own
typed deserializer), a query API over the continuous aggregates, and a dashboard with no build
step: one `index.html`, served static.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/v1/live/stream` | SSE feed; events named `rollup` and `alert` |
| `GET` | `/api/v1/live/alerts` | Recent alerts, newest first |
| `GET` | `/api/v1/telemetry/cars` | Car ids present in the aggregates |
| `GET` | `/api/v1/telemetry/sensors` | Sensor ids present in the aggregates |
| `GET` | `/api/v1/telemetry/rollups` | `carId`, `sensorId`, `resolution=ONE_MINUTE\|ONE_HOUR`, `from`, `to` |

**Live push is SSE, not WebSocket.** The feed is one-way, so a return channel would sit unused, and
it mirrors the real thing, since FIA rules have made F1 telemetry one-way since 2003. A browser
closing a stream is normal, so `AsyncRequestNotUsableException` gets its own no-body handler rather
than becoming a 500.

Queries read the **aggregates, not the raw table**: `telemetry_rollup_1m` and the hierarchical
`telemetry_rollup_1h` on top of it. That is the 2,544 ms → 21 ms.

### `observability/`: the instruments :3000

**OTLP only.** Every bootable service carries `spring-boot-starter-opentelemetry` and exports metrics,
traces, and logs to one `grafana/otel-lgtm` container. No Prometheus registry, no scrape config, no
custom observability beans, because OTel already carries `service_name` from
`spring.application.name`.

The dashboard's headline panel is **consumer lag**, because that is the pipeline's heartbeat: it falls
to zero and stays flat while throughput holds, then climbs without bound the moment the source
outruns the consumer's write ceiling.

Two things that will bite you and are documented in [`observability/README.md`](../observability/README.md):
OTLP renames things (timers in milliseconds, client-side percentiles as a `quantile` label, so
`histogram_quantile()` does not apply), and Grafana panels silently render **completely empty** unless
they carry `fieldConfig.defaults.color`, `mappings`, and `thresholds`.
