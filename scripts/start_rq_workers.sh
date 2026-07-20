#!/bin/sh
# Usage: scripts/start_rq_workers.sh [num_workers]
# RQ workers are single-process by design, so "N workers" means N OS processes.
NUM_WORKERS="${1:-4}"
cd "$(dirname "$0")/.."
. venv/bin/activate
for i in $(seq 1 "$NUM_WORKERS"); do
  rq worker financial_analysis --url redis://localhost:6379/2 &
done
wait
