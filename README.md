# NCD public issue order book

A small JSON HTTP service that takes investor applications for a public NCD issue and allots
them first come, first served against fixed category quotas. It is built to stay correct when
tens of thousands of investors apply in the same second: it never accepts more units than a
category's quota or a series' cap, never lets a PAN exceed its limit, and never records a
retried request twice.

- **Language:** Go 1.24, standard library only (no third-party modules).
- **Datastore:** one Redis, with every state change done by a single Lua script.
- **Design and trade-offs:** [WRITEUP.md](WRITEUP.md). Decision log: [docs/DECISIONS.md](docs/DECISIONS.md).

## Run it

```sh
docker compose up --build        # service on http://localhost:8080, Redis with a persistent volume
curl localhost:8080/readyz       # {"datastore":"up","status":"ready"}
```

No manual steps are needed. The compose file supplies development defaults for `ADMIN_KEY`
(`dev-admin-key`) and `JWT_SECRET`; override both for any real deployment.

| Variable | Default | Meaning |
|---|---|---|
| `ADMIN_KEY` | none, required | Static key for admin endpoints |
| `JWT_SECRET` | none, required, 16+ chars | Signs investor bearer tokens; must be the same on every instance |
| `PAN_HASH_KEY` | derived from `JWT_SECRET` | Keys the PAN hash; keep it stable while any issue is open |
| `REDIS_URL` | `redis://localhost:6379` | `redis://` or `rediss://` (TLS), with optional `user:password@` and `/db` |
| `PORT` | `8080` | Listen port |
| `REDIS_POOL_SIZE` | `128` | Connections used for the allotment scripts |
| `REDIS_AUX_POOL_SIZE` | `32` | Connections for reads, `/readyz`, `/metrics` and close |
| `LOG_LEVEL` | `info` | `debug` also logs health and metrics requests |

The server refuses to start without `ADMIN_KEY` and `JWT_SECRET`, rather than inventing secrets
that would differ per instance and die with every restart.

## One-command burst

```sh
ADMIN_KEY=dev-admin-key ./burst.sh http://localhost:8080
# or: make burst BASE_URL=https://your-service ADMIN_KEY=...
# or, without Go installed: docker compose --profile burst run --rm burst
```

On Windows, run `burst.sh` from Git Bash, or use the compose line above from PowerShell (flags
go after `burst`, e.g. `... run --rm burst -clients 25000 -close-at 0.7 http://app:8080`).

It seeds 20,000 Category IV clients and tokens, then:

1. **Probes** on a fresh issue: body spoofing, 50 parallel requests with one key, same key with a
   different body, one PAN across two client codes (40 parallel ₹1 lakh applications), 10 parallel
   withdraws, a foreign withdraw, malformed input.
2. **Stampede 1:** all 20,000 investors apply at once to a quota far smaller than demand. One in
   ten retries with the same key, half of the multi-series requests list S1+S2+S3 and half
   S3+S2+S1, and one in twenty withdraws straight away.
3. **Stampede 2:** a second issue is closed while the applications are in flight.

It prints the outcome distribution (accepted, declined by reason, 5xx, transport errors), p50 and
p99 latency, and a reconciliation table per category and series, then checks what it observed
against `GET /issues/{id}`, `/issues/{id}/audit` and `/metrics`. It exits 1 if any check fails.

Flags: `-clients 20000`, `-c 5000` (requests in flight at once; raise it together with
`ulimit -n`), `-quota`, `-close-at 0.3`. A full run is in
[docs/sample-burst-output.txt](docs/sample-burst-output.txt).

## API

Admin endpoints take the key as `X-Admin-Key: <key>` (also accepted: `X-API-Key`, or
`Authorization: Bearer <key>`). Investor endpoints take `Authorization: Bearer <token>`.

| Method and path | Who | Result |
|---|---|---|
| `POST /clients` | admin | `201` new client; `200` if the identical client already exists; `409` if it exists with a different PAN or category |
| `POST /auth/token` | admin | `200` `{"token": "...", "token_type": "Bearer", "expires_in": 86400}` |
| `POST /issues` | admin | `201` issue with `id`, `status: "open"`, every category fully available |
| `POST /issues/{id}/applications` | investor | `201` accepted; `200` + `Idempotent-Replay: true` on a retry; `409` + `reason` on a decline |
| `POST /applications/{id}/withdraw` | investor | `200` withdrawn; `404` if unknown or not yours; `409` `already_withdrawn` or `issue_closed` |
| `POST /issues/{id}/close` | admin | `200`; closing twice keeps the first `closed_at` |
| `GET /issues/{id}` | anyone | Per category and series: limit, `accepted_units`, `available_units` (one consistent snapshot) |
| `GET /issues/{id}/audit` | admin | Recomputes accepted units from the application records and compares with the counters |
| `GET /healthz`, `/readyz`, `/metrics` | anyone | Liveness, readiness, Prometheus metrics |

Applications need an `Idempotency-Key` header (1 to 128 printable characters). `client_code`,
`pan` and `category` in the body are ignored: identity comes from the token and the client master.

Decline reasons (`409`): `category_exhausted`, `pan_limit_exceeded`, `idempotency_conflict`,
`issue_closed`, `series_exhausted` (the response lists the series in `"series"`).
Other statuses: `422` malformed input, `400` unparseable JSON, `401` missing or bad token,
`404` unknown issue or application, `503` datastore unreachable (retry with the same key).
Units must be bare JSON integers: `"30"`, `30.5` and `3e1` are `422`.

### Rules this service chose

- **Partial fill: all-or-nothing.** An application is accepted whole, across all its series, or
  not at all. If 50 units are asked for and 30 remain, it is declined `category_exhausted` and the
  30 stay available for the next smaller application.
- **Check order:** idempotency replay or conflict, then issue closed, then PAN limit, then
  category quota, then series caps.
- **Idempotency scope:** issue + client code + key. Lines in a different order are the same
  request. Declines are not recorded, so retrying a declined request is evaluated again. A retry
  of an accepted request always returns the original response, even after a withdrawal or close.
  A withdrawal may carry its own `Idempotency-Key`; a retry with it returns the same success.
- **Sequence numbers** are per issue, start at 1 and have no gaps.

## Observability

- **`GET /healthz`** only says the process is alive; it never touches Redis.
- **`GET /readyz`** performs a real write to Redis with a 1 second deadline, uncached. It returns
  `503` when Redis is down, still loading, read-only or refusing writes.
- **`GET /metrics`** (Prometheus text format):
  - `ncd_applications_accepted_total{issue,category}`
  - `ncd_applications_declined_total{issue,reason}` with the five decline reasons plus `idempotent_replay`
  - `ncd_units_available{issue,category}`, `ncd_series_units_available{issue,series}`
  - `ncd_withdrawals_total{issue}`
  - `ncd_http_request_duration_seconds{route,status}` histogram
  - also `ncd_units_accepted`, `ncd_units_quota`, `ncd_issue_open`, `ncd_last_sequence_no`,
    `ncd_datastore_up`, `ncd_redis_pool_in_use`, `ncd_http_requests_in_flight`
- **How the numbers add up.** The business counters are incremented inside the same Lua script
  that makes the decision, and the gauges are read from the issue record at scrape time. They are
  therefore identical on every instance and survive restarts: with more than one instance,
  aggregate them with `max`, not `sum`. Only the latency histogram is per instance and sums.
  Identities: accepted = HTTP 201s; `idempotent_replay` = HTTP 200 replays; each decline reason =
  HTTP 409s with that reason; `ncd_units_available` = `available_units` in `GET /issues/{id}`.
  `/metrics` covers the 100 most recently created issues.
- **Logs** are one JSON line per request on stdout: `time` (UTC), `request_id` (also returned as
  `X-Request-Id`; a caller-supplied one is honoured), `instance`, `route`, `status`,
  `duration_ms`, and for applications `client_code`, `issue_id`, `outcome`, `reason`, `category`,
  `application_id`, `sequence_no`, `total_units`. Request bodies, PANs, bearer tokens, the admin
  key and the Redis URL are never logged.

## Tests

```sh
make test     # needs redis-server on PATH, or REDIS_TEST_URL=redis://host:port
```

The tests drive the real HTTP handler against a real Redis and cover each item of the brief's
correctness bar: stampede without over-allotment, idempotent retries, the PAN limit across client
codes, token-derived identity, exactly-once withdraw, close as a hard line, FCFS sequence order,
opposite-order multi-series requests, metrics reconciliation, log hygiene, and recovery when
Redis restarts or is unreachable.

## Deploy

See [docs/DEPLOY.md](docs/DEPLOY.md).

## Known limits

- One Redis primary, no automatic failover (see WRITEUP.md, "Consistency vs availability").
- The PAN is never stored: Redis holds a keyed hash of it and the masked form. A system that
  must send the PAN onward (the exchange upload) would read it from the KYC master instead.
- The CI workflow (`.github/workflows/ci.yml`) has not been run yet. The Docker files have: on
  Windows 11 with Docker Desktop 4.100.1, a clean clone came up with `docker compose up --build`,
  the burst passed at 20,000 and at 25,000 investors (close at 70%), and `go test ./... -race`
  passed against Redis 7.4 in a container.
- No UPI mandate hold and no proportionate allotment (the brief's stretch goals).
