#!/usr/bin/env bash
set -euo pipefail

# Q1: Small WordCount run on HDFS

HDFS_IN=/user/anup/q1/input
HDFS_OUT=/user/anup/q1/output

mkdir -p input_q1
echo "Hello World Bye World" > input_q1/file01.txt
echo "Hello Hadoop Goodbye Hadoop" > input_q1/file02.txt

hdfs dfs -mkdir -p "${HDFS_IN}"
hdfs dfs -put -f input_q1/*.txt "${HDFS_IN}/"

hdfs dfs -rm -r -f "${HDFS_OUT}" || true

hadoop jar WordCount.jar "${HDFS_IN}" "${HDFS_OUT}"

echo "=== Output (part-r-00000) ==="
hdfs dfs -cat "${HDFS_OUT}/part-r-00000"
