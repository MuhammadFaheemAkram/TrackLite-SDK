# ---------------------------------------------------------------------------
# TrackLite API image (Phase 8). ONE image, run as several services by
# docker-compose.yml: migrate, (seed), api (x2), worker.
# Built from RoamReady's; the differences are in docs/PHASE_8_SUMMARY.md.
# ---------------------------------------------------------------------------
FROM python:3.15-slim

# No .pyc files; logs go straight to `docker logs` (no buffering).
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Dependencies FIRST, in their own layer: a code change doesn't reinstall them.
# (No system packages needed: asyncpg, argon2 and the others ship wheels.)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Never run as root inside the container. var/ holds the day archives and
# the data-request exports (Phase 6): a volume in Compose, written by the
# worker and read by the API (downloads). A NEW named volume copies this
# folder's owner, so the non-root user can write to it.
RUN useradd --create-home --uid 1000 tracklite \
    && mkdir -p /app/var/archives /app/var/exports \
    && chown -R tracklite /app/var

COPY app ./app
COPY alembic ./alembic
COPY alembic.ini .
COPY scripts ./scripts

USER tracklite
EXPOSE 8012

# The default command is the API: ONE Uvicorn process per container. Compose
# runs two containers (replicas) behind nginx instead of `--workers 2` in one:
# a deploy can then restart them one at a time.
#
#   exec                          Uvicorn becomes PID 1 and gets Docker's SIGTERM
#   --proxy-headers               the client's IP from nginx's X-Forwarded-For
#   --forwarded-allow-ips '*'     ...trusted from any address: ONLY safe because the
#                                 API has no published port (nginx is the only way
#                                 in) AND nginx OVERWRITES X-Forwarded-For with the
#                                 address it saw (deploy/nginx/nginx.conf), so a
#                                 client can't send its own and dodge the login limits
#   --timeout-graceful-shutdown   requests in flight get 10 s after SIGTERM (a live
#                                 stream never ends by itself: it is cut at 10 s,
#                                 and the dashboard's EventSource reconnects)
#   --timeout-keep-alive 75       longer than nginx's keepalive_timeout (60 s): the
#                                 proxy must close idle connections first
CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port 8012 --proxy-headers --forwarded-allow-ips '*' --timeout-graceful-shutdown 10 --timeout-keep-alive 75"]
