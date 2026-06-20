#!/bin/bash
# ============================================================
# 完整流水线脚本 - 从原始数据到 HDFS + Hive
# ============================================================
# 这个脚本演示了完整的数据流：
#   Module 2 (本地模拟) → Module 3 (HDFS 存储) → Hive 查询
#
# 使用方法：
#   chmod +x run_pipeline.sh
#   ./run_pipeline.sh <原始数据文件>
#
# 示例：
#   ./run_pipeline.sh ../module1-kafka-producer/data/kafka_data.txt
# ============================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
PARENT_DIR="$(dirname "$PROJECT_DIR")"
OUT_DIR="${PROJECT_DIR}/out"

if [ ! -d "${OUT_DIR}" ]; then
    echo "[ERROR] Please run build.sh first!"
    exit 1
fi

if [ $# -lt 1 ]; then
    echo "Usage: $0 <rawDataFile> [hdfsBaseDir]"
    echo "Example: $0 ../module1-kafka-producer/data/kafka_data.txt /experiment/airline_result"
    exit 1
fi

RAW_DATA="$1"
HDFS_BASE="${2:-/experiment/airline_result}"
STAGE_DIR="${PROJECT_DIR}/stage"
STEP2_OUTPUT="${STAGE_DIR}/step2_aggregation_result.csv"

echo "============================================"
echo "  Airline Data Pipeline - Full Execution"
echo "============================================"
echo ""
echo "Data flow:"
echo "  ${RAW_DATA}"
echo "    → [Module 2 Simulation] Local aggregation"
echo "    → ${STEP2_OUTPUT}"
echo "    → [Module 3] HDFS partition storage"
echo "    → ${HDFS_BASE}/dt=.../hour=.../part-00000.tsv"
echo "    → [Hive] External table query"
echo ""

# Step 1: 模拟 Module 2 的本地处理（如果已有 Module 2 输出则跳过）
if [ -f "${STEP2_OUTPUT}" ]; then
    echo "[INFO] Step 2 output already exists: ${STEP2_OUTPUT}"
    echo "[INFO] Skipping Module 2 simulation."
else
    echo "========== Step 1/3: Simulate Module 2 Processing =========="
    mkdir -p "${STAGE_DIR}"

    # 用 Python 快速生成聚合（Python 2.7 兼容）
    python -c "
import re, sys
from collections import defaultdict

agg = defaultdict(int)
with open('$RAW_DATA', 'r') as f:
    for line in f:
        parts = line.strip().split(',')
        if len(parts) < 2:
            continue
        log_type = parts[1].strip()
        if log_type != 'ITARES':
            continue
        date_str = parts[2].strip()
        hour_str = parts[3].strip()
        formatted_date = date_str[:4] + '-' + date_str[4:6] + '-' + date_str[6:8]
        last_field = parts[-1]
        for m in re.finditer(r'([A-Z0-9]+):success;', last_field):
            key = formatted_date + ',' + hour_str + ',' + m.group(1)
            agg[key] += 1

with open('$STEP2_OUTPUT', 'w') as f:
    f.write('statDate,statHour,airlineCode,successCount\n')
    for key in sorted(agg.keys()):
        f.write(key + ',' + str(agg[key]) + '\n')
print('Aggregation done: {} groups'.format(len(agg)))
" 2>&1 || {
        echo "[ERROR] Python aggregation failed. Using existing step2 output if available."
        echo "        Or run Module 2 consumer to generate output/aggregation_result.csv."
        exit 1
    }
    echo "[INFO] Step 2 output generated: ${STEP2_OUTPUT} ($(wc -l < ${STEP2_OUTPUT} | tr -d ' ') lines)"
fi

# Step 2: Module 3 - HDFS 存储
echo ""
echo "========== Step 2/3: HDFS Storage (Module 3) =========="
java -cp "${OUT_DIR}" com.college.experiment.storage.ResultStorageJob \
    "${STEP2_OUTPUT}" "${HDFS_BASE}" hdfs

# Step 3: Hive 建表（如果 Hive 可用）
echo ""
echo "========== Step 3/3: Hive External Table =========="
if command -v hive &> /dev/null; then
    echo "[INFO] hive command found, creating external table..."
    cat <<EOF | hive 2>&1 | tail -5
CREATE DATABASE IF NOT EXISTS experiment;
USE experiment;
CREATE EXTERNAL TABLE IF NOT EXISTS airline_success_result (
    airline_code   STRING,
    success_count  BIGINT
)
PARTITIONED BY (dt STRING, hour STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '${HDFS_BASE}';
MSCK REPAIR TABLE airline_success_result;
SELECT COUNT(*) FROM airline_success_result;
EOF
    echo "[INFO] Hive table created and partitions loaded"
else
    echo "[INFO] hive command not found, skipping Hive table creation"
    echo "        Run the SQL in hive/create_result_table.sql manually"
fi

echo ""
echo "============================================"
echo "  Pipeline Complete!"
echo "============================================"
echo ""
echo "Summary:"
echo "  HDFS base dir : ${HDFS_BASE}"
echo "  Step2 output  : ${STEP2_OUTPUT}"
echo ""
echo "Verify in HDFS:"
echo "  hdfs dfs -ls ${HDFS_BASE}"
echo "  hdfs dfs -cat ${HDFS_BASE}/_storage_manifest.txt"
echo ""
echo "Verify in Hive:"
echo "  hive -e 'SELECT * FROM experiment.airline_success_result LIMIT 10;'"

