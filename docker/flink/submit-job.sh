#!/usr/bin/env bash
# Render flink/sql/<job>.sql with the environment and submit it with the SQL client.
# Idempotent: if a job with the same pipeline name is already RUNNING (or restarting),
# it does nothing, so `make up` can be run again safely.
# Restores from the newest retained checkpoint on the shared volume, if there is one, so a
# resubmission after a job manager loss continues with its window and deduplication state
# instead of starting empty (RESTORE_FROM_CHECKPOINT=none to start fresh, for example after
# changing the SQL in a way the old state cannot map onto).
set -euo pipefail

JOB_FILE="${1:-/opt/flink/sql/windows.sql}"
REST="http://${FLINK_REST_HOST:-jobmanager}:${FLINK_REST_PORT:-8081}"
JOB_NAME="${JOB_NAME:-wiki-recentchange-windows}"

for _ in $(seq 1 60); do
  curl -sf "${REST}/overview" >/dev/null && break
  sleep 2
done

active=$(curl -sf "${REST}/jobs/overview" \
  | grep -o "\"name\":\"${JOB_NAME}\"[^}]*\"state\":\"[A-Z]*\"" \
  | grep -cE '"state":"(RUNNING|CREATED|RESTARTING|INITIALIZING|RECONCILING)"' || true)
if [ "${active}" -gt 0 ]; then
  echo "job ${JOB_NAME} is already active; nothing to submit"
  exit 0
fi

rendered=$(mktemp --suffix .sql)
cp "${JOB_FILE}" "${rendered}"
for var in KAFKA_BOOTSTRAP SCHEMA_REGISTRY_URL SOURCE_TOPIC WINDOWS_TOPIC LATE_TOPIC \
           WATERMARK_DELAY_S WINDOW_MINUTES GROUP_ID JOB_NAME DEDUP_TTL; do
  value="${!var:?environment variable ${var} is required}"
  sed -i "s|\${${var}}|${value}|g" "${rendered}"
done
# shellcheck disable=SC2016  # a literal '${' is what we look for
if grep -q '\${' "${rendered}"; then
  echo "unrendered placeholders left in ${JOB_FILE}:" >&2
  # shellcheck disable=SC2016
  grep -n '\${' "${rendered}" >&2
  exit 1
fi

restore_path=""
if [ "${RESTORE_FROM_CHECKPOINT:-auto}" = "auto" ]; then
  # shellcheck disable=SC2012  # newest by modification time; names are Flink's own
  latest=$(ls -1dt /flink-data/checkpoints/*/chk-*/_metadata 2>/dev/null | head -1 || true)
  if [ -n "${latest}" ]; then
    restore_path="file://$(dirname "${latest}")"
    sed -i "1i SET 'execution.state-recovery.path' = '${restore_path}';" "${rendered}"
  fi
fi

echo "submitting ${JOB_NAME} to ${REST}${restore_path:+, restoring from ${restore_path}}"
exec /opt/flink/bin/sql-client.sh -Drest.address="${FLINK_REST_HOST:-jobmanager}" -Drest.port="${FLINK_REST_PORT:-8081}" -f "${rendered}"
