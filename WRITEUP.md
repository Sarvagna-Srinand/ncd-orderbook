# Write-up

## The atomic decision
All state is in one Redis. Every state change is a single Lua script, and Redis runs scripts one
at a time, so each script is a serializable transaction: nothing can read or write between its
first line and its last.

The apply script, in order: look up the client master by the token's subject → idempotency record
(replay or conflict) → issue open? → PAN's open amount + this amount ≤ limit? → category accepted
+ total ≤ quota? → each series accepted + units ≤ cap? → commit: next sequence number, add to the
category, series and PAN counters, write the application and the idempotency record, bump the
metrics counter.

Lua has no rollback, so the rule is **decide first, write last**: every read and check happens
before the first write. That is what makes a multi-series request all-or-nothing.

Only `accepted` is stored; `available = quota − accepted` is computed, so the reconciliation
invariant cannot drift. The PAN limit is keyed by a hash of the PAN, not the client code, so two
client codes with one PAN draw from the same allowance.

**Lock order:** there are no locks. One script holds the whole decision, so two requests naming
S1+S2+S3 and S3+S2+S1 cannot deadlock; one simply runs before the other. In PostgreSQL I would
get the same result with row locks taken in a fixed order: category, series by code, PAN.

**Partial fill:** all-or-nothing across the whole application.

## Idempotency
The record lives in a per-issue Redis hash, field `client_code|key`, written by the same script
that moves the quota, so there is no window between "units taken" and "key remembered". It holds
a hash of the canonical body (lines sorted by series) plus the original response fields. Same key
and same hash returns the original with `200` and `Idempotent-Replay: true`; a different hash is
`409 idempotency_conflict`. Declines are not recorded because they change nothing. Keys live
while the issue is open and for 7 days after close.

## Close and withdraw races
Close is one script that sets `closed` and stamps the time from the Redis clock. Any apply or
withdraw either completed before that script ran or sees `closed`; there is no third case.
Sequence numbers and commit times are produced inside the commit, on the same clock.
Withdraw is one script that checks the status is still `accepted` before flipping it and
subtracting the stored units, so of ten parallel withdraws exactly one subtracts. Units are only
ever added by an accept and subtracted by that application's single withdraw, so `available`
cannot exceed the quota.

## Hot-row throughput
The ceiling is one Redis thread executing scripts, plus one disk sync per batch: with
`appendfsync always` Redis syncs once per event-loop turn, shared by all connections served in
that turn. Measured on the live deployment (2 vCPU, 8 GB), load sent over the internet from
another machine: 25,000 investors (30,093 requests with retries), 5,000 in flight, about 3,000
requests per second, p99 2.0 s, zero 5xx. Both cores were at 95-100% throughout, shared by the
service and Redis, so the limit was CPU on that box, not the counter. Through the HTTPS proxy
the same burst also had zero 5xx but ran at about 1,000 per second (p99 14.6 s), since TLS uses
the same two cores; on a 14-core machine the direct path reached 8,000 per second. To raise it without giving up correctness: more service instances (they share no
state), and one Redis per issue or group of issues, since issues never share keys. I would not
split a single category counter across shards; that trades away the exact FCFS order.

## Downstream failure (design only)
Accepting and uploading to the exchange must not be one step, or an exchange outage would stop
the book. On accept, the script would also append the application to a Redis stream (same atomic
step: a transactional outbox). An uploader reads the stream, sends each bid with the application
id as the exchange's idempotency reference, and acknowledges only on success, retrying with
backoff. Applications show `upload_status` (pending, confirmed, rejected). If the exchange
rejects a bid for good, a compensating withdrawal returns the units and the investor is told.
Before close-of-day, a reconciliation compares accepted applications with exchange confirmations.

## Consistency vs availability
Consistency wins. If Redis is unreachable the service answers `503`, `/readyz` goes red, and
nothing is accepted in memory. With `appendfsync always` an acknowledged application is on disk
before the client hears back. The weak point is failover: Redis replication is asynchronous, so a
replica promoted automatically could miss acknowledged applications and re-sell their units. So:
single primary, no automatic promotion; in production either require `WAITAOF` (Redis 7.2+)
before acknowledging, or keep Redis as the admission gate and make PostgreSQL the ledger. A
client that got a timeout retries with the same key and learns what happened.

## What would page me at 10:02
- Any 5xx on the application route, or `ncd_datastore_up == 0` / `/readyz` failing.
- `ncd_units_available < 0`, or available + accepted ≠ quota (should be impossible; page anyway).
- Accepts flat while the issue is open and units remain (stuck, not sold out).
- p99 latency on the application route above 2 s, or the Redis pool pinned at its size.
- Not a page: a spike in `category_exhausted`. That is the system working.

## AI usage
> **To be completed by me before submission; this must be my own honest account.**
> Facts so far: the design, code, tests, burst tool and this draft were produced with Claude
> (Anthropic) in one working session, on my direction to build the assignment end to end. Two
> separate Claude reviewer agents challenged the design and then the code; their findings that
> changed the result are marked "(review)" in `docs/DECISIONS.md`. Every commit carries a
> `Co-Authored-By: Claude` trailer.
> Still to add: which decisions I made or overrode myself, and what I verified by hand.

## What I'd do next
1. PostgreSQL ledger behind the Redis gate, fed by the outbox stream; then the exchange uploader.
2. UPI mandate hold: `blocked` → `accepted` on an idempotent bank callback, with expiring holds.
3. Rate limiting per client code, and token revocation.
4. Proportionate allotment for oversubscribed days.
5. Alert rules and a dashboard checked into the repo.
