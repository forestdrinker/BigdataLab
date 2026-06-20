#!/bin/bash
# ============================================================
# 本地演示运行脚本 - 无需 Hadoop/HDFS，纯本地文件系统测试
# ============================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
OUT_DIR="${PROJECT_DIR}/out"

if [ ! -d "${OUT_DIR}" ]; then
    echo "Please run build.sh first!"
    exit 1
fi

if [ $# -lt 1 ]; then
    echo "Usage: $0 <inputFile> [outputDir]"
    echo "Example: $0 ../module2-kafka-consumer/output/aggregation_result.csv"
    echo "Example: $0 /path/to/step2_output.csv ./my_output"
    exit 1
fi

INPUT="$1"
OUTPUT="${2:-./output_local}"

echo "========== Module 3: Local Storage Demo =========="
echo "Input  : ${INPUT}"
echo "Output : ${OUTPUT}"

java -cp "${OUT_DIR}" com.college.experiment.storage.LocalStorageDemo "${INPUT}" "${OUTPUT}"
