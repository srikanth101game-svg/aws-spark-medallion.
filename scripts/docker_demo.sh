#!/usr/bin/env bash
# One command for the free Docker stack (GitHub Codespaces, Linux or Mac with Docker):
#   1. builds and starts SeaweedFS (S3), Spark master+worker (EMR), Postgres (Snowflake), Airflow
#   2. waits for Airflow, then triggers the DAG for the three sample days, oldest first
#   3. waits for the runs and prints the gold tables
#
#   usage: ./scripts/docker_demo.sh          # start + run + show gold   (same as: make demo)
#          ./scripts/docker_demo.sh up       # only start the stack      (same as: make up)
set -euo pipefail
cd "$(dirname "$0")/../docker"

DAG=shopstream_medallion_docker
DATES=(2026-12-04 2026-12-05 2026-12-06)

echo ">>> Starting the stack (first time: builds 2 images, ~10 minutes. Later: ~30 seconds)"
docker compose up -d --build

echo ">>> Waiting for Airflow to load the DAG"
for i in $(seq 1 90); do
  if docker compose exec -T airflow airflow dags list -o plain 2>/dev/null | grep -q "$DAG"; then
    echo "    Airflow is ready."
    break
  fi
  if [[ $i -eq 90 ]]; then
    echo "Airflow did not come up in 15 minutes. Look at: docker compose -f docker/docker-compose.yml logs airflow" >&2
    exit 1
  fi
  sleep 10
done

cat <<MSG

>>> Stack is up. Open the PORTS tab in VS Code (or http://localhost:<port> on your own machine):
      8080  Airflow (no login)
      8081  Spark master UI
      8888  SeaweedFS file browser -> add /buckets/ to the address
MSG

[[ "${1:-}" == "up" ]] && exit 0

echo ">>> Triggering the DAG for ${DATES[*]} (they run one after another, ~5 minutes in total)"
for d in "${DATES[@]}"; do
  docker compose exec -T airflow airflow dags trigger "$DAG" --logical-date "${d}T00:00:00+00:00" >/dev/null 2>&1 \
    && echo "    triggered $d" \
    || echo "    $d already has a run (Airflow allows one run per date). Re-run it with: make rerun DAY=$d"
done

echo ">>> Waiting for the runs to finish (watch them live in Airflow on port 8080)"
for i in $(seq 1 120); do
  runs=$(docker compose exec -T airflow airflow dags list-runs "$DAG" -o plain 2>/dev/null || true)
  ok=$(grep -c "success" <<<"$runs" || true)
  bad=$(grep -c "failed" <<<"$runs" || true)
  printf "\r    succeeded: %s/3   failed: %s   " "$ok" "$bad"
  if [[ $bad -gt 0 ]]; then
    echo; echo "A run failed. Open Airflow (port 8080), click the red square, then Logs." >&2
    exit 1
  fi
  [[ $ok -ge 3 ]] && { echo; break; }
  if [[ $i -eq 120 ]]; then echo; echo "Still running after 20 minutes; check Airflow." >&2; exit 1; fi
  sleep 10
done

echo ">>> Gold tables"
docker compose exec -T airflow python /opt/shopstream/scripts/show_gold.py --env docker
echo
echo "Done. Stop the stack with: make down   (and STOP THE CODESPACE when you finish, see docs/CODESPACES.md)"
