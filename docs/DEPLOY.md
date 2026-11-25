# Deploying

The service needs two things from a host: a container for the Go binary, and a Redis whose data
survives restarts (persistence on, no key eviction, Lua scripts allowed).

## Option A: any small VPS (recommended)

The repository's own compose file is the deployment, so what the graders clone is what runs.

```sh
git clone <repo> && cd <repo>
cat > .env <<EOT
ADMIN_KEY=$(openssl rand -hex 24)
JWT_SECRET=$(openssl rand -hex 32)
DOMAIN=ncd.example.com
EOT
docker compose --profile tls up --build -d     # Caddy obtains the HTTPS certificate for DOMAIN
curl https://ncd.example.com/readyz
ADMIN_KEY=<the key> ./burst.sh https://ncd.example.com
```

Without a domain, drop `--profile tls` and use `http://<server-ip>:8080`.
Logs under load: `docker compose logs -f app`.

## Option B: a platform with managed Redis

Deploy the Dockerfile as a web service and set `ADMIN_KEY`, `JWT_SECRET` and `REDIS_URL`
(`rediss://user:password@host:port` for TLS). Point the platform's health check at `/healthz`,
not `/readyz`, so a Redis blip does not restart a healthy process.

Check these before trusting a managed Redis with this service:

- **Persistence is on.** A free cache tier that loses data on restart loses the order book.
- **Eviction policy is `noeviction`.** Any `allkeys-*` policy can silently delete applications.
- **Lua (`EVAL`/`EVALSHA`) is allowed** and there is no small daily command quota: one burst run
  is roughly 100,000 commands.
- **The platform's proxy limits.** Some proxies cap concurrent connections per instance and
  answer with their own 502/503 above that; raise the limit or the burst will show errors the
  service never produced.
- **Sleep on idle.** If the platform stops idle services, the first request after a pause is slow
  but must still succeed; data must come back from the Redis volume.

## After deploying

1. `curl <url>/readyz` returns 200.
2. `ADMIN_KEY=... ./burst.sh <url>` ends with `RESULT: PASS`.
3. Restart the app container and check `GET /issues/{id}` for the burst's issue still reconciles.
4. Send the URL and the admin key privately; never commit them.
