#!/usr/bin/env bash
set -euo pipefail

JOBMANAGER_HOST="${FLINK_JOBMANAGER_HOST:-flink-jobmanager}"
JOBMANAGER_PORT="${FLINK_JOBMANAGER_PORT:-8081}"
JAR_PATH="/opt/flink/usrlib/fraud-detector.jar"
MAIN_CLASS="com.frauddetection.FraudDetector"
JOB_NAME="FraudDetection"

echo "[submit-job] Waiting for JobManager REST at ${JOBMANAGER_HOST}:${JOBMANAGER_PORT}..."
until nc -z "${JOBMANAGER_HOST}" "${JOBMANAGER_PORT}" >/dev/null 2>&1; do
  sleep 2
done
echo "[submit-job] JobManager is reachable."

echo "[submit-job] Checking for an already-running '${JOB_NAME}' job..."
if /opt/flink/bin/flink list -r -m "${JOBMANAGER_HOST}:${JOBMANAGER_PORT}" 2>/dev/null | grep -q "${JOB_NAME}"; then
  echo "[submit-job] '${JOB_NAME}' is already running; tailing to keep the container alive."
else
  echo "[submit-job] Submitting fraud-detector.jar to ${JOBMANAGER_HOST}:${JOBMANAGER_PORT}..."
  /opt/flink/bin/flink run \
      -d \
      -m "${JOBMANAGER_HOST}:${JOBMANAGER_PORT}" \
      -c "${MAIN_CLASS}" \
      "${JAR_PATH}"
  echo "[submit-job] Job submitted successfully."
fi

echo "[submit-job] Streaming JobManager logs; container will stay alive."
exec tail -F /dev/null
