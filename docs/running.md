[← Back to the README](../README.md)

# Running Pitwall

## Prerequisites

| | |
|---|---|
| **JDK 25** | `java -version` should say 25 |
| **Docker** | daemon running; `docker ps` must work |
| **Disk** | ~5 GB for images on first run |
| **Free host ports** | `9092` Kafka · `5434` Postgres · `3000` Grafana · `4327`/`4328` OTLP · `8081`/`8082`/`8083` services |

Nothing else to install. Maven comes from the wrapper, and `protoc` is downloaded by the build.

## One command

```bash
./scripts/pitwall.sh start
```

`scripts/pitwall.sh` is the supported way to run the platform. It is not a convenience wrapper around
`docker compose up`; it enforces the startup order the pipeline actually needs.

**What `start` does, in order:**

1. **Infrastructure.** `docker compose up -d`, then blocks until Kafka, TimescaleDB, and otel-lgtm
   each report `healthy`, not merely *started*. A service that connects to a Kafka which is still
   electing a controller fails in confusing ways, so it waits.
2. **Build if needed.** If any service jar is missing, it runs `./mvnw clean install -DskipTests`.
   Present jars are reused; `PITWALL_BUILD=1` forces a rebuild.
3. **Services, in dependency order**, each one waited on before the next starts:
   - `pitwall-stream-processor` (8082) **first**, because it runs Flyway. It owns the schema, so it
     must have created the tables before anything queries them.
   - `pitwall-serving` (8083) next, so the dashboard is already listening when data starts flowing.
   - `pitwall-source` (8081) **last**, so nothing is generated into a pipeline that cannot receive it.

   Each runs detached via `setsid nohup`, so they survive closing the terminal. Pids go to
   `.run/<service>.pid`, logs to `.run/logs/<service>.log`.

**First run takes a while:** ~5 GB of images to pull and a full Maven build. Later runs start in
under a minute.

You should end on:

```
Pitwall is up

  Dashboard    http://localhost:8083
  Grafana      http://localhost:3000
  Source API   http://localhost:8081/api/v1/source/status
```

## Check it is actually ingesting

Open **http://localhost:8083**. The status pill should read `live` and the numbers should be moving.
Or from a terminal:

```bash
curl -s localhost:8081/api/v1/source/status   # actualEventsPerSecond should be non-zero
./scripts/pitwall.sh status                   # every service ✓, every container healthy
```

## Every command

| Command | What it does |
|---|---|
| `start [profile]` | Containers → build if needed → all three services, in order |
| `stop` | Stops the three services. **Leaves the containers up.** |
| `stop --all` | Stops the services *and* the containers |
| `restart [profile]` | `stop` then `start`; how you switch load profile |
| `status` | Each service: running, port, pid, and whether it answers health. Then container status. |
| `logs` | Tails all three logs at once |
| `logs <service>` | Tails one: `source`, `processor`, `serving` |
| `reset` | Stops everything, clears the Kafka topics and all Kafka Streams state |
| `help` | The same list, from the script |

```bash
./scripts/pitwall.sh start race        # 20 cars x 100 channels
./scripts/pitwall.sh logs processor    # watch the consumer keep up, or not
./scripts/pitwall.sh restart breakit   # switch profile
./scripts/pitwall.sh stop              # done for now, containers stay warm
PITWALL_BUILD=1 ./scripts/pitwall.sh start   # after changing code
```

## Load profiles

The profile applies to **the source only**; it is the size of the firehose. Omit it for the default.

| Profile | Cars | Channels each | Rate scale | For |
|---|---|---|---|---|
| *(none)* / `dev` | 5 | 20 | 0.1 | Poking at it. Comfortable on a laptop. |
| `race` | 20 | 100 | 1.0 | A full grid at realistic volume, about 232,000 events/sec |
| `breakit` | 20 | 300 | 4.0 | Past the real grid's wire volume, to find the ceiling |

`breakit` is meant to fail. The consumer's sustainable ceiling is ~5,000 writes/second into the
compressed hypertable, so lag will climb. That is the demonstration, not a bug. Kafka absorbs it
without loss.

## Two commands that are deliberately non-obvious

**`stop` leaves the containers running.** Kafka and TimescaleDB are slow to come back and you almost
always want them for the next run. Use `stop --all` when you actually want the ports back.

**`reset` does not touch your data.** It wipes the three Kafka topics, the Kafka Streams internal
topics, and the Streams state directory, then tells you so. The services recreate the topics they
declare on the next start. `telemetry_event` rows are kept; truncate manually if you want a clean
store.

You need `reset` after **changing the wire format**. Kafka Streams keeps internal repartition topics,
and if they still hold JSON when the app restarts expecting Protobuf, the deserializer fails hard and
kills the Streams client with `Not a valid TelemetryEventMessage`. Deleting the three application
topics is not enough on its own: the state directory has to go, and so do the Streams internal
topics, which is what `reset` handles.

Two things in `reset` are less obvious than they look, and both were bugs before they were features:

- **The Streams reset runs with `--force`.** Stopping the services does not expire the consumer group
  members immediately, so `kafka-streams-application-reset.sh` refuses with `Consumer group
  'pitwall-rollups' is still active`. That failure used to be swallowed, leaving the suppress-state
  changelogs in place, and the next start flushed *hours-old windows* into `telemetry.rollups` where
  they arrived looking exactly like live data. `reset` now verifies no `pitwall-rollups-*` topic
  survived rather than trusting the exit code.
- **The processor declares `telemetry.events` as well as the source.** It consumes that topic but
  starts before the source, so when only the source declared it, a reset left the processor's Streams
  client rebalancing against a topic that did not exist yet and shutting down permanently with
  `MissingSourceTopicException`. That fails quietly in the worst way: the service stays healthy, raw
  writes keep landing, and rollups simply never appear. `KafkaAdmin` creates declared topics before
  the Streams lifecycle starts, so declaring it in both places closes the window.

## Where things live

| | |
|---|---|
| **Dashboard** | http://localhost:8083 |
| **Grafana** | http://localhost:3000 (anonymous, or `admin` / `pitwall`) |
| Source control API | http://localhost:8081/api/v1/source/status |
| Health endpoints | `localhost:8082/actuator/health`, `localhost:8083/actuator/health` |
| OTLP endpoint | `localhost:4328` (HTTP), `localhost:4327` (gRPC) |
| TimescaleDB | `localhost:5434`, database `pitwall`, `pitwall` / `pitwall` |
| Logs and pids | `.run/logs/*.log`, `.run/*.pid` |

## If something will not start

| Symptom | Cause and fix |
|---|---|
| `Bind for 0.0.0.0:XXXX failed: port is already allocated` | Another stack owns that port. Change the host side of the mapping in `docker-compose.yml`. This is why Postgres is on **5434** and OTLP on **4328**, not their defaults. |
| A service never goes green | `./scripts/pitwall.sh logs <service>`; it is almost always Kafka or Postgres not reachable |
| `Not a valid TelemetryEventMessage` in the processor log | Kafka still holds records in the other wire format. `./scripts/pitwall.sh reset` |
| `missing ...jar, run with PITWALL_BUILD=1` | The jar was cleaned away. Do exactly that. |
| Service reports "already running" but nothing answers | A stale pid in `.run/`. `./scripts/pitwall.sh stop`, then start again. |
| Grafana dashboard is empty | Give it 30s; metrics arrive over OTLP every 5s and panels need a couple of points |
| IntelliJ cannot resolve `TelemetryEvent` | The IDE has a stale module list. Maven tool window → **Reload All Maven Projects** |

## Driving it by hand

Useful when you want one service in a debugger. Same order the script uses, and the processor still
has to be first because it runs the migrations:

```bash
docker compose up -d
./mvnw clean install                                     # integration tests need Docker
./mvnw -pl pitwall-stream-processor -am spring-boot:run  # consumer + rollups   :8082
./mvnw -pl pitwall-serving -am spring-boot:run           # the pit wall         :8083
./mvnw -pl pitwall-source -am spring-boot:run            # generator            :8081
```

Everything connects to `localhost`, so the services run on the host and only the infrastructure is
containerised. With no compose running at all, the source still works on its own:

```bash
./mvnw -pl pitwall-source -am spring-boot:run -Dspring-boot.run.arguments=--pitwall.source.sink=logging
```

## Turn the dial

Watch the effect on the dashboard (http://localhost:8083) and in Grafana (http://localhost:3000).

```bash
# 20 cars, 100 channels each, about 232,000 events/second
curl -X PUT localhost:8081/api/v1/source/load -H 'Content-Type: application/json' \
     -d '{"cars":20,"sensorsPerCar":100,"rateScale":1.0}'

# break it on purpose: send the firehose straight at Postgres
curl -X PUT localhost:8081/api/v1/source/sink -H 'Content-Type: application/json' \
     -d '{"name":"database"}'

# lose the radio link, then replay the backlog with duplicates
curl -X PUT localhost:8081/api/v1/source/faults/dropout -H 'Content-Type: application/json' \
     -d '{"active":true}'
curl -X POST localhost:8081/api/v1/source/faults/replay

# push one sensor past its threshold and watch alerts appear on the dashboard
curl -X PUT localhost:8081/api/v1/source/faults/anomaly -H 'Content-Type: application/json' \
     -d '{"carId":"CAR-04","sensorId":"brake-temperature-front-left"}'
```

The full control plane is in [`pitwall-source/README.md`](../pitwall-source/README.md).
