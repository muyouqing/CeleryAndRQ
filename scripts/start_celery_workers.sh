#!/bin/sh
# Usage: scripts/start_celery_workers.sh [concurrency]
CONCURRENCY="${1:-4}"
cd "$(dirname "$0")/.."
. venv/bin/activate
celery -A celery_app.celery_app worker --loglevel=info --concurrency="$CONCURRENCY" -Ofair
