#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# RUN a one-off command of TrackLite with the server's settings
# (/etc/tracklite/tracklite.env), as the tracklite user, in /opt/tracklite/tracklite-api.
#
#     sudo bash /opt/tracklite/tracklite-api/deploy/ec2/run.sh <command> [arguments]
#
# A module name runs with "python -m". Examples:
#     sudo bash /opt/tracklite/tracklite-api/deploy/ec2/run.sh scripts.seed_demo_data
#     sudo bash /opt/tracklite/tracklite-api/deploy/ec2/run.sh alembic current
#     sudo bash /opt/tracklite/tracklite-api/deploy/ec2/run.sh alembic current
# ---------------------------------------------------------------------------

set -euo pipefail

APP_USER="tracklite"
APP_DIR="/opt/tracklite/tracklite-api"
ENV_FILE="/etc/tracklite/tracklite.env"

if [ "$(id -u)" -ne 0 ]; then
    echo "Run me with sudo: sudo bash $0 $*" >&2
    exit 1
fi
if [ "$#" -eq 0 ]; then
    sed -n '3,/^# ---/p' "$0" | sed 's/^# \{0,1\}//; /^---/d'
    exit 1
fi

# "scripts.create_admin" (a module name) means "python -m scripts.create_admin".
if [[ "$1" != */* && "$1" == *.* && "$1" != *.py ]]; then
    set -- python -m "$@"
fi

# Same user, folder, settings and sandbox-free environment as the service,
# with a terminal attached, so a script can ask questions (passwords).
pty="--pipe"
if [ -t 0 ] && [ -t 1 ]; then
    pty="--pty"
fi
exec systemd-run --quiet --wait --collect "$pty" \
    --uid="$APP_USER" --gid="$APP_USER" \
    --working-directory="$APP_DIR" \
    --property=EnvironmentFile="$ENV_FILE" \
    --setenv=PATH="$APP_DIR/.venv/bin:/usr/local/bin:/usr/bin:/bin" \
    "$@"
