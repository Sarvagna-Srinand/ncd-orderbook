# Design decisions

Each decision lists what was chosen, the alternatives, and why. Status: DRAFT, under review.

## D1. Language: Go, standard library only
- One static binary, small image, goroutine-per-request handles 20k concurrent connections.
- No third-party modules: net/http, crypto/hmac (JWT HS256), log/slog (JSON logs), hand-written
  Prometheus text output and a small RESP (Redis protocol) client.
- Alternative: Java/Spring Boot or Rust (what the company runs). Rejected for build weight and time.

## D2. Datastore: one Redis primary, AOF with appendfsync=always, maxmemory-policy=noeviction
- Every state-changing operation is ONE Lua script. Redis runs scripts one at a time on a single
  thread, so each script is a serializable transaction over all the keys it touches.
- Alternative: PostgreSQL with `UPDATE ... SET accepted = accepted + n WHERE accepted + n <= quota`
  or `SELECT ... FOR UPDATE` in a fixed lock order (category -> series by code -> PAN).
  This is the conventional system-of-record choice.
- Why Redis here: (a) the problem is one hot counter; serial script execution removes lock waits,
  deadlocks and retry loops entirely; (b) one round trip per application; (c) build sandbox has a
  Redis server but no PostgreSQL server or driver, so only the Redis design could be load-tested
  before submission.
- Known cost: failover. Redis replication is asynchronous, so a promoted replica can miss
  acknowledged writes. Mitigation in production: WAIT / WAITAOF before acknowledging, or keep
  Redis as the admission gate and stream accepted applications into PostgreSQL as the ledger.

## D3. The atomic decision (apply script), in order
Go validates stateless input first (401, 404 issue, 422). Then one EVALSHA does:
1. read client master (pan_ref, category) by token subject
2. idempotency lookup `client|key`: same body hash -> replay; different -> idempotency_conflict
3. issue status != open -> issue_closed
4. per-PAN limit: open_amount[category|pan_ref] + amount > limit -> pan_limit_exceeded
5. category: accepted + total > quota -> category_exhausted
6. each series: accepted + units > cap -> series_exhausted (names the series)
7. commit: seq = HINCRBY issue seq; category/series accepted += units; PAN open amount += amount;
   write application hash; write idempotency record; bump metrics counter. All or nothing.
- Only `accepted` is stored per category and series. `available = quota - accepted` is derived,
  so "available + accepted == quota" cannot drift.
- Partial fill rule: ALL-OR-NOTHING for the whole application.
- No locks, so no lock order. (For Redis Cluster, all keys of one issue would share a hash tag.)

## D4. Idempotency
- Record `issue:<id>:idem` field `<client_code>|<key>` -> `<body_hash>|<application_id>`, written
  in the same script as the quota movement.
- Body hash = SHA-256 of canonical lines (sorted by series). Ignored body fields are not hashed.
- Scope: (issue, client code, key). Replay returns 200 + original body + `Idempotent-Replay: true`.
- Declines are not recorded: a decline moves nothing, so re-evaluating a retried decline is safe.
- Go generates the application id before calling the script. If a network retry of the same call
  finds a record with its own id, it reports 201 (first response was lost), not a replay.
- Lifetime: until 7 days after issue close (one EXPIRE on the hash at close).

## D5. Withdraw and close
- Withdraw script: application missing or owned by another client -> 404; issue not open ->
  issue_closed; status already withdrawn -> already_withdrawn (409); else flip status, subtract
  units from category and series accepted, subtract amount from PAN open amount.
  One script, so 10 parallel withdraws give exactly one success, and units return exactly once.
- Close script: set status=closed, closed_at=Redis TIME. Scripts are serial, so any apply or
  withdraw either finished before close ran, or sees status=closed. Sequence numbers come from
  the same script as the commit, so none is issued after close.

## D6. Identity
- JWT HS256, sub = client code, exp 24h. PAN and category always come from the client master.
- `client_code`, `pan`, `category` in the request body are ignored.
- Client master is immutable: re-POST with same data is 200, different data is 409.
- Admin endpoints: static ADMIN_KEY env, accepted as `X-Admin-Key` or `Authorization: Bearer`.
- PAN never appears in URLs, logs or Redis key names (keys use HMAC(PAN) = pan_ref).

## D7. Metrics that survive restarts and multiple instances
- Business counters (accepted, declined by reason, withdrawals) are incremented INSIDE the Lua
  scripts in a Redis hash; gauges are read from the issue hash at scrape time.
  So every instance reports the same global numbers and a restart loses nothing.
- Only the latency histogram is in-process (per instance, sum across instances).

## D8. Decline HTTP mapping
- 409 + `reason` for the five table reasons, plus `already_withdrawn` for the withdraw loser.
- 422 malformed (missing key header, empty lines, units <= 0, unknown or duplicate series, below
  min_units), 400 unparseable JSON, 401 bad token, 404 unknown issue/application, 503 datastore down.
