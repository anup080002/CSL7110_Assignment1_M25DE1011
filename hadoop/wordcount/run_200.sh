#!/usr/bin/env bash
set -euo pipefail

# Q7: Run WordCount on 200.txt

LOCAL_200=~/CSL7110/Assignment1/data/D184MB/D184MB/200.txt
HDFS_IN=/user/anup/input/200.txt
HDFS_OUT=/user/anup/output_wc_200

hdfs dfs -mkdir -p /user/anup/input
hdfs dfs -put -f "${LOCAL_200}" "${HDFS_IN}"

hdfs dfs -rm -r -f "${HDFS_OUT}" || true
hadoop jar WordCount.jar "${HDFS_IN}" "${HDFS_OUT}"

hdfs dfs -getmerge "${HDFS_OUT}" ~/CSL7110/Assignment1/output_200.txt

echo "=== First 30 lines of merged output ==="
head -n 30 ~/CSL7110/Assignment1/output_200.txt
