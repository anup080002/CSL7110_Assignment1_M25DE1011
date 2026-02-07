#!/usr/bin/env bash
set -euo pipefail

# Q9: Split maxsize experiments on 200.txt
# Because 200.txt is ~8.3MB, we use 1MB–16MB split sizes to see different mapper counts.

HDFS_IN=/user/anup/input/200.txt

declare -a SPLITS=(1048576 2097152 4194304 16777216)

mkdir -p q9_logs

for s in "${SPLITS[@]}"; do
  OUT="/user/anup/out_wc_${s}"
  LOG="q9_logs/run_${s}.log"
  hdfs dfs -rm -r -f "${OUT}" || true
  echo "Running split.maxsize=${s} ..."
  hadoop jar WordCount.jar "${HDFS_IN}" "${OUT}" "${s}" | tee "${LOG}"
done

echo
echo "=== Summary (split, map tasks, TOTAL_JOB_TIME_MS) ==="
for s in "${SPLITS[@]}"; do
  LOG="q9_logs/run_${s}.log"
  echo "--- ${LOG} ---"
  grep -E "INFO_SPLIT_MAXSIZE_BYTES|Launched map tasks|TOTAL_JOB_TIME_MS" "${LOG}" || true
done
