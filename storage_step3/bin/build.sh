#!/bin/bash
# ============================================================
# Module 3 编译脚本 (Linux / Hadoop VM)
# ============================================================
# 使用方法：
#   chmod +x build.sh
#   ./build.sh
# ============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
SRC_DIR="${PROJECT_DIR}/src"
OUT_DIR="${PROJECT_DIR}/out"

echo "========== Module 3: Compile Result Storage =========="
echo "Source dir : ${SRC_DIR}"
echo "Output dir : ${OUT_DIR}"

# 清理旧的编译结果
rm -rf "${OUT_DIR}"
mkdir -p "${OUT_DIR}"

# ========================================================
# 第1步：编译核心模块（纯 JDK，不依赖外部 jar）
# ========================================================
CORE_FILES=(
    "${SRC_DIR}/com/college/experiment/storage/ResultRecord.java"
    "${SRC_DIR}/com/college/experiment/storage/ResultRecordParser.java"
    "${SRC_DIR}/com/college/experiment/storage/HdfsCli.java"
    "${SRC_DIR}/com/college/experiment/storage/ResultStorageJob.java"
    "${SRC_DIR}/com/college/experiment/storage/LocalStorageDemo.java"
)

echo ""
echo "[INFO] Compiling core modules (pure JDK, no external deps)..."

# Java 7 兼容编译
JAVAC_CMD="javac"
JAVAC_VERSION=$("${JAVAC_CMD}" -version 2>&1 || true)

# 如果默认 javac 不存在，尝试找 JDK 7 的 javac
if [ -z "${JAVAC_VERSION}" ] || echo "${JAVAC_VERSION}" | grep -q "not found"; then
    for candidate in \
        /usr/local/jdk1.7.0_261/bin/javac \
        /usr/local/jdk/bin/javac \
        /usr/java/jdk1.7*/bin/javac \
        /usr/lib/jvm/java-7*/bin/javac; do
        if [ -x "${candidate}" ]; then
            JAVAC_CMD="${candidate}"
            break
        fi
    done
fi

echo "[INFO] Using javac: ${JAVAC_CMD}"

"${JAVAC_CMD}" -encoding UTF-8 -source 1.7 -target 1.7 \
    -d "${OUT_DIR}" \
    "${CORE_FILES[@]}"

echo "[INFO] Core modules compiled successfully"

# ========================================================
# 第2步：尝试编译 HBase 模块（需要 HBase jar）
# ========================================================
HBASE_FILE="${SRC_DIR}/com/college/experiment/storage/HBaseStorageJob.java"

if [ -f "${HBASE_FILE}" ]; then
    echo ""
    echo "[INFO] Attempting to compile HBase module..."

    # 找 HBase 安装目录
    HBASE_HOME_CANDIDATES=(
        "${HBASE_HOME}"
        /usr/local/hbase
        /usr/local/hbase-1.2.6
        /opt/hbase
        /home/hadoop/hbase
    )

    HBASE_LIB=""
    for hb in "${HBASE_HOME_CANDIDATES[@]}"; do
        if [ -d "${hb}/lib" ]; then
            HBASE_LIB="${hb}/lib"
            break
        fi
    done

    if [ -n "${HBASE_LIB}" ]; then
        echo "[INFO] Found HBase lib: ${HBASE_LIB}"

        # 构建 HBase classpath
        HBASE_CP="${OUT_DIR}"
        for jar in "${HBASE_LIB}"/*.jar; do
            HBASE_CP="${HBASE_CP}:${jar}"
        done

        # 也加入 Hadoop 的 jar（HBase 依赖它）
        HADOOP_LIB=""
        for hdp in /usr/local/hadoop /opt/hadoop /home/hadoop/hadoop; do
            if [ -d "${hdp}/share/hadoop/common" ]; then
                HADOOP_LIB="${hdp}"
                break
            fi
        done

        if [ -n "${HADOOP_LIB}" ]; then
            for jar in "${HADOOP_LIB}"/share/hadoop/common/*.jar \
                       "${HADOOP_LIB}"/share/hadoop/common/lib/*.jar \
                       "${HADOOP_LIB}"/share/hadoop/hdfs/*.jar; do
                if [ -f "${jar}" ]; then
                    HBASE_CP="${HBASE_CP}:${jar}"
                fi
            done
        fi

        "${JAVAC_CMD}" -encoding UTF-8 -source 1.7 -target 1.7 \
            -d "${OUT_DIR}" -cp "${HBASE_CP}" \
            "${HBASE_FILE}" 2>&1 && \
            echo "[INFO] HBase module compiled successfully" || \
            echo "[WARN] HBase module compilation failed (may be missing jars - this is optional)"
    else
        echo "[WARN] HBase not found, skipping HBase module (this is optional, extra credit only)"
        echo "       To compile HBase module, set HBASE_HOME and re-run:"
        echo "       HBASE_HOME=/path/to/hbase ./bin/build.sh"
    fi
fi

# ========================================================
# 输出结果
# ========================================================
echo ""
echo "========== Compilation Complete =========="
echo ""
echo "Compiled classes:"
find "${OUT_DIR}" -name "*.class" | sort | while read cls; do
    echo "  ${cls#${OUT_DIR}/}"
done
echo ""
echo "Available entry points:"
echo "  1. LocalStorageDemo   - 本地测试（无需 Hadoop）"
echo "  2. ResultStorageJob   - HDFS 存储"
echo "  3. HBaseStorageJob    - HBase 存储（需 HBase 集群，额外加分）"
echo ""
echo "Run commands:"
echo "  ./bin/run_local_demo.sh <inputFile>"
echo "  ./bin/run_hdfs_storage.sh <inputFile> <hdfsBaseDir>"
echo "  ./bin/run_hbase_storage.sh <inputFile> [tableName]"
echo ""
echo "Quick test (no Hadoop required):"
echo "  java -cp out com.college.experiment.storage.LocalStorageDemo ../module2-kafka-consumer/output/aggregation_result.csv"

