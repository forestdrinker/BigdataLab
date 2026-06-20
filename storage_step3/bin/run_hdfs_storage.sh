#!/bin/bash
# ============================================================
# HDFS 存储运行脚本 - 将聚合结果上传至 HDFS
# ============================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
OUT_DIR="${PROJECT_DIR}/out"

if [ ! -d "${OUT_DIR}" ]; then
    echo "Please run build.sh first!"
    exit 1
fi

if [ $# -lt 2 ]; then
    echo "Usage: $0 <inputFile> <hdfsBaseDir> [hdfsCommand]"
    echo ""
    echo "Arguments:"
    echo "  inputFile     - 步骤2聚合结果文件"
    echo "  hdfsBaseDir   - HDFS 目标根目录，如 /experiment/airline_result"
    echo "  hdfsCommand   - 可选，hdfs 命令路径 (默认: hdfs)"
    echo ""
    echo "Example:"
    echo "  $0 ../module2-kafka-consumer/output/aggregation_result.csv /experiment/airline_result"
    exit 1
fi

INPUT="$1"
BASE_DIR="$2"
HDFS_CMD="${3:-hdfs}"

echo "========== Module 3: HDFS Result Storage =========="
echo "Input file    : ${INPUT}"
echo "HDFS base dir : ${BASE_DIR}"
echo "HDFS command  : ${HDFS_CMD}"
echo ""

# 检查 HDFS 命令是否可用
if ! command -v ${HDFS_CMD} &> /dev/null; then
    echo "[ERROR] HDFS command not found: ${HDFS_CMD}"
    echo "        Make sure Hadoop is installed and in PATH"
    exit 1
fi

java -cp "${OUT_DIR}" com.college.experiment.storage.ResultStorageJob "${INPUT}" "${BASE_DIR}" "${HDFS_CMD}"
