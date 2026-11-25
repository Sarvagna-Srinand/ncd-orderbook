# Design decisions

Each entry: what was chosen, what else was considered, and why. Entries marked **(review)** were
added or changed after two independent reviews of the design and then of the code.

## D1. Go, standard library only
One static binary and a goroutine per request handle 20,000 concurrent connections comfortably.
No third-party modules: `net/http`, `crypto/hmac` (HS256 tokens), `log/slog` (JSON logs), a
hand-written Prometheus text writer and a ~250-line Redis client. Nothing to download at build
time, and every line can be explained. Considered: Java/Spring Boot or Rust (what the company
runs); rejected for build weight within a one-day budget.

## D2. One Redis primary; every state change is one Lua script
Redis executes scripts one at a time on a single thread, so each script is a serializable
transaction over everything it touches. Run with `appendonly yes`, `appendfsync always` and
`maxmemory-policy noeviction`.

Considered: PostgreSQL with a guarded update
(`UPDATE ... SET accepted = accepted + n WHERE accepted + n <= quota`) or `SELECT ... FOR UPDATE`
in a fixed lock order (category, then series by code, then PAN). That is the conventional choice
for a system of record and would be equally correct.

Why Redis here: the problem is one hot counter, and serial execution removes lock waits, lock
ordering, deadlocks and retry loops altogether; one round trip decides an application. Also, the
environment this was built in had a Redis server but no PostgreSQL server or driver, so only the
Redis design could be load-tested before submission, and an untested datastore layer was not
acceptable. Cost: failover (see WRITEUP.md).

## D3. Decide first, write last **(review)**
Lua scripts have no rollback. If a script errored after its first write, "all or nothing" would
be false. So every script reads and checks everything first and only then writes; nothing after
the first write can fail a check.

Apply order: client master lookup → idempotency (replay or conflict) → issue open → per-PAN limit
→ category quota → series caps → commit (sequence number, counters, application record,
idempotency record, metrics counter).

Only `accepted` is stored per category and series; `available` is always computed as
`quota - accepted`, so the two cannot drift apart.

## D4. Partial fill: all-or-nothing
Simplest rule to state and to prove, and it is the same rule the brief already demands for
multi-series requests. A request larger than what remains is declined and the remainder stays
available for a smaller request.

## D5. Idempotency
- Record: `issue:<id>:idem`, field `<client_code>|<key>`, written by the same script that moves
  the quota. It stores the body hash and everything needed to rebuild the original response, so a
  replay is one step with no second read **(review)**.
- Body hash: SHA-256 of the lines sorted by series. Ignored body fields are not hashed.
- Scope: issue + client code + key. Client codes cannot contain `|`, so fields cannot collide.
- Declines are not recorded: they move nothing, so evaluating a retried decline again is safe.
- Lifetime: while the issue is open, then 7 days after close.
- Lost replies **(review)**: the service proposes the application id before calling the script.
  If the script ran but its reply was lost, the automatic re-send finds its own id and reports
  `201`, not a replay. Decline and replay counters use a one-shot marker so a re-sent script is
  counted once. A test puts a reply-dropping proxy in front of Redis to prove this.

## D6. Withdraw and close
- Withdraw: unknown or foreign application → `404` (indistinguishable on purpose); issue not open
  → `issue_closed`; already withdrawn → `already_withdrawn`; else one script flips the status and
  gives back category units, series units and PAN amount, using the amounts stored on the
  application. Ten parallel withdraws: exactly one success.
- Close: one script sets `closed` and stamps `closed_at` from Redis `TIME`. Because scripts are
  serial, any apply or withdraw either finished before it or sees `closed`. Sequence numbers and
  commit times come from the same script as the commit, on the same clock, so neither can be
  later than the close.
- Close uses separate connections so it is not queued behind the applications it must cut off
  **(review)**.

## D7. Identity and PAN
- HS256 token, subject = client code, 24h expiry, fixed header (the algorithm cannot be chosen
  by the caller). Category and PAN reference always come from the client master.
- The client master is immutable: the same client again is `200`, different data is `409`.
- The PAN is never stored **(review)**. Redis holds `pan_ref = HMAC-SHA256(key, PAN)` and the
  masked PAN. Two client codes with one PAN get the same `pan_ref`, which is all the limit needs.
  The PAN is upper-cased and trimmed first so case cannot split a limit.

## D8. Metrics that survive restarts and multiple instances
Business counters are incremented inside the scripts and gauges are read from the issue record at
scrape time (one `HGETALL` per issue, so each issue is one consistent snapshot). Every instance
reports the same global values and a restart loses nothing. Only the latency histogram is
in-process. Trade-off: these are global values, so across instances aggregate with `max`.

## D9. Two connection pools **(review)**
A stampede queues thousands of requests for the script pool (128 connections). Issue polls,
`/readyz`, `/metrics` and close use a second pool (32) so they are answered promptly. Found by
measuring: before the split, `/readyz` could exceed its 1 second deadline mid-burst.

## D10. Failing closed
If Redis cannot confirm a decision the answer is `503` and nothing is accepted in memory.
After a network error the pool drops all idle connections and retries once on a fresh one
(found in review: a Redis restart used to leave a tail of 503s). After a timeout it does not
retry, because the first command may still be running.
