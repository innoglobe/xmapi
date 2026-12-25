# xmapi: companies service

A REST service in Go that creates, reads, changes and deletes companies. Every change is saved in PostgreSQL and sent
as an event to Kafka. No event is lost when Kafka is down or the service crashes.

## Quick start

You need Docker with Compose, and `make` for the short commands. Go is not needed.

```sh
docker compose up -d --build --wait   # or: make up
```

The first start downloads the images. When the command ends, everything is ready. These ports of your machine must be
free: 3000, 4317, 5432, 8080, 9090, 9091, 9092, 16686 and 24224.

```sh
TOKEN=$(make -s token)   # valid for one hour

# Create a company
curl -i localhost:8080/v1/companies \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"name": "Acme", "description": "Widgets", "employees": 42, "registered": true, "type": "Corporations"}'

# Read, change and delete it. The ID is in the answer above.
ID=...
curl -i localhost:8080/v1/companies/$ID
curl -i -X PATCH localhost:8080/v1/companies/$ID \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/merge-patch+json' \
  -d '{"employees": 50}'
curl -i -X DELETE localhost:8080/v1/companies/$ID -H "Authorization: Bearer $TOKEN"
```

- **Events:** `make events` prints all events in Kafka, until Ctrl-C.
- **Traces:** [localhost:16686](http://localhost:16686) shows each request in Jaeger, from HTTP through the database to
  Kafka.
- **Metrics:** [localhost:3000](http://localhost:3000) shows them in Grafana: requests, errors, durations, waiting
  events and the database. Grafana starts about 15 seconds after the API.
- **Logs:** they are at the end of the same page, from Loki. Each request has a line with its status, duration and
  `trace_id`, and for a change also the user. Click a line and then "Open the trace" to see where
  the time went. Failures of the service (5xx) have the level `ERROR`; refused requests (4xx) are mistakes of the client
  and have `INFO`. "Explore" in the menu searches the logs, for example `{service_name="xmapi"} | json | status >= 400`.
  `docker compose logs -f api` prints them without Grafana.
- **Alerts:** [localhost:9091/alerts](http://localhost:9091/alerts) shows the [rules](deploy/prometheus/alerts.yml) and
  which of them fire. Sending messages is a task of the platform.
- **Load tests:** this local setup has practically no limit of requests per client, and it records every trace, which
  costs some speed. `make run` uses the limits of [config.yaml](config.yaml): 100 requests per second for one address.
- **Check everything at once:** `make smoke` creates and deletes a company and looks for its two events and its logs.
- **Stop:** `make down`, or `docker compose down`. The companies, events and metrics stay, the logs and traces do not.
  `docker compose down -v` deletes everything.

<details>
<summary>Without <code>make</code></summary>

```sh
TOKEN=$(docker compose run --rm -T dev-keys token mint --private-key /keys/private.pem)

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic xm.companies.v1 --from-beginning
```
</details>

## Requirements

| Asked for | Where it is |
|---|---|
| Create, patch, delete and get one company | [handlers.go](internal/httpapi/handlers.go), [service.go](internal/company/service.go) |
| The attributes of a company | [values.go](internal/company/values.go), and again as constraints in the [database](migrations/00001_init.sql). The [table below](#api) lists them |
| Unique name | A unique constraint, so it also holds for simultaneous requests |
| Only authenticated users can create, update and delete | [auth.go](internal/httpapi/auth.go) |
| Clear instructions | [Quick start](#quick-start), [Development](#development) |
| Production ready | Time limits, request limits, health checks, a clean stop, logs, metrics and traces. See [Configuration](#configuration) |
| **Plus:** an event for each change, with Kafka | [outbox.go](internal/postgres/outbox.go) saves it, [relay.go](internal/outbox/relay.go) sends it |
| **Plus:** Docker image for production | [Dockerfile](Dockerfile): 32 MB, no shell, not root |
| **Plus:** external services in Docker | [docker-compose.yml](docker-compose.yml) |
| **Plus:** REST | [openapi.yaml](api/openapi.yaml) |
| **Plus:** JWT | [verifier.go](internal/auth/verifier.go) |
| **Plus:** integration tests | With a real PostgreSQL and Kafka, up to the [end-to-end test](internal/app/e2e_integration_test.go) |
| **Plus:** linter | [.golangci.yml](.golangci.yml), also in the [CI](.github/workflows/ci.yml) |
| **Plus:** configuration file | [config.yaml](config.yaml) |

## API

| Attribute | In the API | Rules |
|---|---|---|
| ID | `id` | A UUID. The service creates it |
| Name | `name` | Required, 1 to 15 characters, unique |
| Description | `description` | Optional, at most 3000 characters |
| Amount of Employees | `employees` | Required, a whole number from 0 |
| Registered | `registered` | Required, `true` or `false` |
| Type | `type` | Required: `Corporations`, `NonProfit`, `Cooperative` or `Sole Proprietorship` |

Each answer also has `version`, `createdAt` and `updatedAt`.

| Request | Token | Success | Notes |
|---|---|---|---|
| `POST /v1/companies` | yes | 201 | |
| `GET /v1/companies/{id}` | no | 200 | 304 if `If-None-Match` has the current version |
| `PATCH /v1/companies/{id}` | yes | 200 | JSON Merge Patch: send only what changes, `null` clears the description |
| `DELETE /v1/companies/{id}` | yes | 204 | |

- **Versions:** each company has a version, which is also its `ETag`. Send it in `If-Match`, and your change is refused
  with 412 if somebody else was faster.
- **Errors** have one format (RFC 9457) and list all fields that break a rule at once. Only a wrong JSON type, such as
  text instead of a number, and fields that the server sets, such as `id`, are reported alone and first. Each error has a
  `traceId`, which finds the request in the logs and in Jaeger.
- **Trying again:** a 503 can also mean that the change was saved, but the answer from the database got lost. All
  requests can simply be sent again. If the first one was saved, a second `POST` gets 409, because the name is unique, a
  `DELETE` gets 404, and a `PATCH` changes nothing, or gets 412 with `If-Match`.

## How it works

```
                           one transaction
 client ──HTTP──► API ───────────────────────► PostgreSQL
                                               ├─ companies
                                               └─ outbox ──► relay ──► Kafka ──► consumers
```

The API never talks to Kafka. It saves the change and its event in the same transaction, so there is never one without
the other. The relay reads the waiting events and sends them. If Kafka is down, the API keeps working and the events
wait. If only some events cannot be sent, for example because one partition is down, the other companies' events still
go out.

**What consumers can rely on**

- Every event arrives at least once, on the topic `xm.companies.v1`.
- The events of one company first arrive in the order of the changes.
- After a failure, events can arrive again, also older ones. They keep their `id` and their `version`. So a consumer
  applies an event only if its `version` is greater than the last one it has seen for that company. It must also remember
  the version of deleted companies. Otherwise a repeated event could bring one back.

**If something fails**

| What fails | What happens |
|---|---|
| Kafka is down, or refuses an event | The event stays in the outbox and is sent again until Kafka has confirmed it |
| The relay crashes | The next one starts with the oldest event that is not marked as sent. An event that was sent but not marked yet is sent twice |
| A consumer crashes | Kafka remembers its position, so it goes on from there. It should save its position after its work, not before |
| A consumer has lost its data | It reads the topic from the beginning, as far back as Kafka keeps it. The service can also send the events of the last 7 days (`relay.retention`) again: `UPDATE outbox SET published_at = NULL WHERE ...` |

Events are in the CloudEvents format and contain the complete company and who made the change. An update also names the
changed fields: [an example](internal/cloudevent/testdata/updated.json).

**The code** is organised around the domain. [internal/company](internal/company) has all business rules and knows
nothing about HTTP, SQL or Kafka. The packages around it connect it to the outside.

## Main decisions

| Decision | Instead of | Why |
|---|---|---|
| Events through an outbox table | Sending to Kafka after the commit | A crash between the two steps would lose the event |
| One active relay, chosen with a database lock | Several relays side by side | Two relays could swap two events of the same company. A second one waits and takes over |
| PostgreSQL | A document database | One transaction for company and event, a real unique constraint, and the lock for the relay |
| SQL by hand with `pgx` | An ORM | There are few queries, and the locks and errors stay visible |
| Row lock for a change, `If-Match` optional | The last write wins | Two changes of different fields never undo each other. A client that needs more sends `If-Match` |
| Go's own HTTP router and UUIDs | A framework | They do all that is needed, with fewer dependencies |
| JSON Merge Patch | `PUT`, or JSON Patch | Simple for a flat object, and it can tell "not sent" from `null` |
| Tokens signed with a key pair (ES256) | A shared secret | The service has only the public key, so nobody can make tokens with what it knows |
| Request limits in the service | Only at the gateway | One client cannot take everything, and a sudden peak gets a quick 503 instead of a long wait |
| No cache | Redis | Reading by ID is already fast, and a cache can return old data. `ETag` saves sending the same answer again |

## Configuration

All settings and their defaults are in [config.yaml](config.yaml). Each can be changed with an environment variable:
`http.read_timeout` becomes `XMAPI_HTTP__READ_TIMEOUT`, and the values of a list are separated by commas, without
spaces. The two passwords come only from the environment: `XMAPI_DATABASE__PASSWORD` and `XMAPI_KAFKA__PASSWORD`. An
unknown setting or a wrong value stops the start.

**In production**

- Run `xmapi migrate up` first, then `xmapi serve` and `xmapi relay` as separate deployments. Only the local setup runs
  both in one process.
- Create the Kafka topic first, with 3 replicas and `min.insync.replicas=2`. With fewer, the loss of one Kafka server can
  lose events that were already confirmed. Choose enough partitions at the start: adding some later sends a company to
  another partition, and its new events could overtake the old ones.
- Set `auth.public_key_file`, `auth.issuer` and `auth.audience` to those of your identity provider, and turn on TLS for
  the database and Kafka.
- The API speaks plain HTTP, so TLS must end at the gateway in front of it.
- Behind a gateway or load balancer, set `rate_limit.trusted_proxies` to its network. Otherwise all clients together
  share the limit of one address.
- Each API instance opens up to 20 database connections (`database.max_conns`) and each relay two. All together must stay
  below `max_connections` of PostgreSQL, also while old and new instances run side by side.
- On Kubernetes, set `enableServiceLinks: false`. For a Service with the name `xmapi`, Kubernetes otherwise adds variables
  such as `XMAPI_PORT`, and the service refuses to start because it does not know that setting.
- Run the container read-only and without extra privileges, as [docker-compose.yml](docker-compose.yml) does.
- The service writes its log to the standard output and leaves collecting it to the platform, as Loki does in
  the local setup.
- The log contains the address of each client and the name of who changes something. Keep it only as long as your rules
  for personal data allow.
- Port 9090 is internal. It has `/healthz`, `/readyz` and `/metrics`. The most important metric is
  `outbox_oldest_pending_age_seconds`: when it grows, events are not getting out.
- On SIGTERM the service finishes the requests and events in progress, in at most 25 seconds.

## Development

This needs Go 1.27 and Docker. `make` alone lists all commands.

```sh
make db kafka migrate   # PostgreSQL, Kafka and the tables
make run                # the service, without a container; not together with "docker compose up"
make dev-token          # a token for it
make jaeger             # optional, for the traces
```

| Command | What it checks |
|---|---|
| `make lint` | Style and common mistakes |
| `make test` | Unit tests, with the race detector |
| `make test-integration` | All tests, with PostgreSQL and Kafka in containers |
| `make fuzz` | Random input for the validation and the decoding |
| `make vuln` | Known vulnerabilities in the dependencies |
| `make alerts` | The alert rules for Prometheus |

## Assumptions

- **Reading is public.** Changes need a token with the scope `companies:write`.
- **The service checks tokens but does not issue them.** `make token` is only for development.
- **Names** have 1 to 15 characters, not bytes. `Acme` and `ACME` are the same name. Control characters and invisible
  characters are refused, because two different names could look the same. For the same reason, the normal space is the
  only one that is allowed.
- **The ID** comes from the service. A request that contains one is refused.
- **Delete** really deletes. The event contains the last state of the company.
- **A patch that changes nothing** succeeds, but makes no new version and no event.

## What comes next

- **Features:** keys from the identity provider that change without a restart (JWKS), an `Idempotency-Key` for safe
  retries of `POST`, and a list of companies if somebody needs it.
- **Tests:** a load test, and a check of all answers against the OpenAPI file.
- **More traffic:** the API has no state, so more instances are enough at first. After that come read replicas and a
  connection pooler for PostgreSQL. For more events, several relays can each take a fixed share of the companies, which
  keeps the order.
