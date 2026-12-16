# ☁️ Deployment: TrackLite API on AWS EC2 (next to the other APIs)

> **Goal:** run this API and its worker on the same EC2 instance as SpendWise and the other APIs, at its own path:
> **`https://<domain>/tracklite/`** (SpendWise: `/spendwise/`, Movie Explorer: `/movieexplorer/`, Evently: `/evently/`, Momentum: `/momentum/`, ConnectHub: `/connecthub/`, DevJourney: `/devjourney/`, RoamReady: `/roamready/`, FlagKit: `/flagkit/`).
>
> **Stack:** git pull + Python venv + systemd + Nginx + HTTPS, the same scripts-over-SSH setup as the other APIs, plus Redis on the server. The instance itself and every concept are explained in SpendWise-APi's [docs/DEPLOY_EC2.md](https://github.com/MuhammadFaheemAkram/SpendWise-APi/blob/main/docs/DEPLOY_EC2.md). This page covers what's different for TrackLite.

---

## 🏗 The picture

```
 phone (SDK) ──HTTPS──► Nginx :443  (one site, one certificate: /etc/nginx/sites-available/apis)
 dashboard              ├─ /spendwise/...  ──► spendwise-api.service   127.0.0.1:8000
                        ├─ ...
                        └─ /tracklite/...  ──► tracklite-api.service   127.0.0.1:8012 ──┬─► Neon (TrackLite DB, PostgreSQL 17+)
                                               tracklite-worker.service (arq jobs) ─────┤
                                                                                         └─► Redis 127.0.0.1:6379, database 8
```

| File | Role |
|---|---|
| `deploy/ec2/setup_server.sh` | **Once per server:** packages (with **Redis**, localhost only), swap and uv (skipped if another API already did them), the `tracklite` user, clone + venv in `/opt/tracklite/tracklite-api`, the `var/archives` and `var/exports` folders, secrets file, both systemd units, this API's Nginx path, first deploy. Safe to run again |
| `deploy/ec2/deploy.sh` | **Every deploy:** `git pull --ff-only` → `uv pip install -r requirements.txt` → `alembic upgrade head` → restart the API **and** the worker → wait for `/health` |
| `deploy/ec2/run.sh` | **One-off commands** with the server's settings, as the `tracklite` user: seed demo data, `alembic current` |
| `deploy/ec2/tracklite-api.service` | systemd unit: `uvicorn app.main:app` on `127.0.0.1:8012 --root-path /tracklite`, one process, restart on crash, sandboxed |
| `deploy/ec2/tracklite-worker.service` | systemd unit: `arq app.jobs.worker.WorkerSettings` (partitions, counters, people and sessions, rollups, retention and day archives, data requests, the volume alert); 40 s to stop so running jobs can finish |
| `deploy/ec2/nginx-apis.conf` | The shared Nginx site (same file as in the other repos; whichever API is set up first creates it) |
| `deploy/ec2/nginx-location-tracklite.conf` | This API's path: `/tracklite/` → `127.0.0.1:8012` (`/etc/nginx/apis.d/tracklite.conf`) |
| `deploy/ec2/tracklite.env.example` | Template for `/etc/tracklite/tracklite.env` (`DATABASE_URL`, `PGSSLMODE`, `REDIS_URL`, `JWT_SECRET_KEY`, `ARCHIVE_DIR`, `EXPORT_DIR`, the demo values) |

**How the path works:** Nginx strips `/tracklite` before passing the request on, so the API's routes don't change (`/tracklite/v1/batch` reaches the app as `/v1/batch`). `--root-path /tracklite` makes Swagger at `/tracklite/docs` load `/tracklite/openapi.json`.

**The live view.** `GET /api/v1/projects/{id}/events/live` is a Server-Sent Events stream. It works through the shared site with no extra Nginx rule: the API sends `X-Accel-Buffering: no` (so Nginx passes each event on at once) and a heartbeat every 15 s (so Nginx's 60 s read timeout never cuts a quiet stream).

**What runs, compared with docker-compose.yml:** the API (one process instead of two replicas, for memory) and the worker. Neon replaces the `db` container, the server's Redis replaces `redis`, `migrate` is a step of `deploy.sh` and `seed` is `run.sh scripts.seed_demo_data`. Not on the server: the `proxy` container's load balancing and batch retries (with one API process there is nothing to balance; the SDKs retry a failed batch themselves, and an event sent twice is stored once), and Jaeger (`OTEL_ENABLED=false`).

---

## 🛠 Deploy it (once)

**0. Order matters on the existing server.** SpendWise must be on the shared site first (its `setup_server.sh` moves it from `/` to `/spendwise/`). This script checks and stops with that instruction if SpendWise still has its old site. On a fresh server it doesn't matter.

**1. A Neon database for TrackLite** (its own project or database, not another API's), on **PostgreSQL 17 or newer** (18 is what docker-compose.yml runs). Every ingest transaction starts with `SET LOCAL transaction_timeout`, which PostgreSQL 16 doesn't have: on 16, `POST /v1/batch` answers `500`. Neon asks for the version when you create the project. Copy its **direct** connection string (the host without `-pooler`).

**2. Log in and run the setup:**

```bash
ssh spendwise-ec2
curl -fsSLo setup_tracklite.sh https://raw.githubusercontent.com/MuhammadFaheemAkram/TrackLite-SDK/main/deploy/ec2/setup_server.sh
sudo bash setup_tracklite.sh
```

It installs Redis if it isn't there yet (`redis-cli ping` → `PONG`), and reuses the shared site's domain and HTTPS certificate.

**3. Fill in the secrets:**

```bash
sudo nano /etc/tracklite/tracklite.env
```

- `DATABASE_URL`: Neon's URL **changed in two places**, because TrackLite's async driver (asyncpg) refuses Neon's `?sslmode=require&channel_binding=require`:

  ```
  Neon gives:  postgresql://USER:PASSWORD@ep-xxxx.eu-central-1.aws.neon.tech/neondb?sslmode=require&channel_binding=require
  Use:         postgresql+asyncpg://USER:PASSWORD@ep-xxxx.eu-central-1.aws.neon.tech/neondb
  ```

  Keep `PGSSLMODE=require` (already in the file): asyncpg reads it, so every connection still uses TLS.
- `JWT_SECRET_KEY`: generate it with the command in the file.
- `REDIS_URL`, `ARCHIVE_DIR`, `EXPORT_DIR`, the pool sizes and `WORKER_MAX_JOBS` are already right for this server.

**4. First deploy:**

```bash
sudo bash /opt/tracklite/tracklite-api/deploy/ec2/deploy.sh
```

→ `Healthy: {"status":"ok","database":"ok"}` and the public URL. From your Mac: `https://<domain>/tracklite/docs`.

**5. Your project and its write key.** Register in Swagger (`POST /api/v1/auth/register`), log in with **Authorize**, then `POST /api/v1/projects`: you're its OWNER, and the answer holds the project's first write key (`tl_live_...`) **once**. Copy it; the server keeps only its hash. More keys, rotation and revoking are under `/api/v1/projects/{id}/keys` (see "Rotating a key" in the README).

Optional, demo data: add `DEMO_USER_PASSWORD=...` and `DEMO_WRITE_KEY=tl_live_...` to the env file, then:

```bash
sudo bash /opt/tracklite/tracklite-api/deploy/ec2/run.sh scripts.seed_demo_data
```

It creates `demo@tracklite.app` (OWNER) and `viewer@tracklite.app` (VIEWER) with that password, and the "TrackLite Sample" project (`7e1a1c4e-5b0d-4c1e-9a3f-2d6b8c0e4f17`) with that write key. For a test server, not a real one.

**6. Point the SDKs at it.** The base URL is **`https://<domain>/tracklite/`** (the SDKs call `GET /v1/config` and `POST /v1/batch` under it), with the project's write key.

---

## 🔁 Every deploy after that

Push to GitHub, then:

```bash
ssh spendwise-ec2 'sudo bash /opt/tracklite/tracklite-api/deploy/ec2/deploy.sh'
```

It only restarts `tracklite-api` and `tracklite-worker`; the other APIs keep running. While the API restarts (a few seconds), the SDKs keep their events and send them again; nothing is lost and nothing is counted twice.

**Files the worker writes.** Day archives (raw events past a project's retention, every hour at :20) go to `var/archives`, data-request exports to `var/exports` (picked up every minute at :25). Both are in the app folder but not in git, so a deploy never touches them. Exports expire after 7 days. Archives are kept, because they are the only copy of the old events, so watch the disk (`df -h`) when projects keep a short retention. Back the folder up if you need those events.

| Task | Command |
|---|---|
| Status | `sudo systemctl status tracklite-api tracklite-worker` |
| Live logs (API / worker) | `sudo journalctl -u tracklite-api -f` / `sudo journalctl -u tracklite-worker -f` |
| Restart without deploying | `sudo systemctl restart tracklite-api tracklite-worker` |
| Ready? (Postgres) | `curl -s http://127.0.0.1:8012/ready` |
| Jobs waiting in the queue | `redis-cli -n 8 zcard arq:queue` |
| Disk used by archives and exports | `sudo du -sh /opt/tracklite/tracklite-api/var/*` |
| Which migration the database is on | `sudo bash /opt/tracklite/tracklite-api/deploy/ec2/run.sh alembic current` |
| All APIs' paths | `ls /etc/nginx/apis.d/` |
| Memory with all APIs | `free -h` |

---

**The SDKs and the dashboard:** the base URL for the EC2 server is `https://<domain>/tracklite/`.
