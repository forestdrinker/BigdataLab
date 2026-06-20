#!/bin/bash
# ============================================================
# HBase 存储运行脚本 - 将聚合结果写入 HBase (额外加分项)
# ============================================================
# 前置条件：
#   1. HBase 集群已启动 (start-hbase.sh)
#   2. HBase 表已创建: hbase shell hbase/create_airline_table.txt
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
    echo "Usage: $0 <inputFile> [tableName] [zkQuorum]"
    echo ""
    echo "Arguments:"
    echo "  inputFile   - 步骤2聚合结果文件"
    echo "  tableName   - HBase 表名 (默认: experiment:airline_success_result)"
    echo "  zkQuorum    - ZooKeeper 地址 (默认: localhost:2181)"
    echo ""
    echo "Prerequisites:"
    echo "  1. HBase is running"
    echo "  2. Table created: hbase shell hbase/create_airline_table.txt"
    echo ""
    echo "Example:"
    echo "  $0 ../module2-kafka-consumer/output/aggregation_result.csv"
    echo "  $0 step2.tsv airline_success_result master:2181"
    exit 1
fi

INPUT="$1"
TABLE="${2:-experiment:airline_success_result}"
ZK="${3:-localhost:2181}"

echo "========== Module 3: HBase Result Storage =========="
echo "Input file : ${INPUT}"
echo "Table name : ${TABLE}"
echo "ZK quorum  : ${ZK}"
echo ""

# 添加 HBase 依赖到 classpath
HBASE_HOME="${HBASE_HOME:-/usr/local/hbase}"
HBASE_CP=""
if [ -d "${HBASE_HOME}/lib" ]; then
    HBASE_CP=$(find "${HBASE_HOME}/lib" -name "*.jar" | tr '\n' ':')
fi

CLASSPATH="${OUT_DIR}:${HBASE_CP}"

java -cp "${CLASSPATH}" com.college.experiment.storage.HBaseStorageJob "${INPUT}" "${TABLE}" "${ZK}"
