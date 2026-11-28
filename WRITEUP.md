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
that turn. Live (2 vCPU, burst over the internet): 25,000 investors, 30,093 requests, 5,000 in
flight, about 3,000 requests/s, p99 2.0 s, zero 5xx, both cores at 95-100%. So the limit was CPU
on the box, not the counter. Through the HTTPS proxy: zero 5xx, about 1,000/s, p99 14.6 s, as
TLS shares those cores. To raise it without giving up correctness: more service instances (they
share no state), and one Redis per issue or group of issues, since issues never share keys. I
would not split one category counter across shards; that trades away exact FCFS order.

## Downstream failure (design only)
Accepting and uploading must not be one step, or an exchange outage would stop the book. On
accept, the script would also append the application to a Redis stream in the same atomic step
(a transactional outbox). An uploader sends each bid with the application id as the exchange's
idempotency reference and acknowledges only on success, retrying with backoff. Applications show
`upload_status` (pending, confirmed, rejected). A final rejection triggers a compensating
withdrawal and tells the investor. A daily reconciliation compares accepts with confirmations.

## Consistency vs availability
Consistency wins. If Redis is unreachable the service answers `503`, `/readyz` goes red, and
nothing is accepted in memory; with `appendfsync always` an acknowledged application is on disk
first. The weak point is failover: replication is asynchronous, so an auto-promoted replica could
miss acknowledged applications and re-sell their units. So: one primary, no automatic promotion;
in production require `WAITAOF` (Redis 7.2+) before acknowledging, or make PostgreSQL the ledger
behind the Redis gate. A client that timed out retries with the same key and learns the outcome.

## What would page me at 10:02
- Any 5xx on the application route, or `ncd_datastore_up == 0` / `/readyz` failing.
- `ncd_units_available < 0`, or available + accepted ≠ quota (should be impossible; page anyway).
- Accepts flat while the issue is open and units remain (stuck, not sold out).
- p99 latency on the application route above 2 s, or the Redis pool pinned at its size.
- Not a page: a spike in `category_exhausted`. That is the system working.

## AI usage
I built this with Claude (Anthropic) as the main tool. I gave it the brief and directed the work
end to end; it wrote the design, code, tests, burst tool and the first draft of this write-up.
My decisions: Redis rather than PostgreSQL for the hot counter, all-or-nothing partial fill, and
Go with the standard library only. Two separate Claude reviewer agents challenged the design and
then the code; findings that changed the result are marked "(review)" in `docs/DECISIONS.md`.
I read the Lua scripts myself.

Shipping was a second session, with a friend helping on setup and on his laptop. Claude ran the
Docker setup, burst and race tests for the first time on Windows and fixed two real problems:
`burst.sh` failing under Git Bash, and the HTTPS proxy answering 502 under load while the
service had none. It deployed to Google Cloud and ran the 25,000-investor burst against the live
URL. It also caught its own mistake: a cold-start check passed before the VM had actually
rebooted, so it re-checked until it had. I then ran the 25,000-investor burst against the live
URL myself (RESULT: PASS) and recorded the live logs under load; a scan of those logs found no
PAN, token or admin key. Every commit carries a `Co-Authored-By: Claude` trailer.

## What I'd do next
1. PostgreSQL ledger behind the Redis gate, fed by the outbox stream; then the exchange uploader.
2. UPI mandate hold: `blocked` → `accepted` on an idempotent bank callback, with expiring holds.
3. Rate limiting per client code, and token revocation.
4. Proportionate allotment for oversubscribed days.
5. Alert rules and a dashboard checked into the repo.
