#!/usr/bin/env bash
# Starts the Flink JobManager, then submits the feature job once a TaskManager
# has registered. Skips submission if a job is already running, so restarting
# the container does not create duplicates.
set -u

/docker-entrypoint.sh jobmanager &
JM_PID=$!

until curl -sf http://localhost:8081/overview | grep -q '"taskmanagers":[1-9]'; do
  sleep 2
done

if curl -sf http://localhost:8081/jobs/overview | grep -q '"state":"RUNNING"'; then
  echo "[start-jobmanager] feature job already running"
else
  echo "[start-jobmanager] submitting /opt/sql/features.sql"
  /opt/flink/bin/sql-client.sh -f /opt/sql/features.sql || echo "[start-jobmanager] submission failed"
fi

wait "$JM_PID"
