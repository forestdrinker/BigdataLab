# Module 3 完整运行指南（从零开始）

## 0. 清理环境（之前跑过的先清理）

```bash
hdfs dfs -rm -r -f /experiment/airline_result
```

```bash
echo "disable 'airline_success_result'" | hbase shell -n && echo "drop 'airline_success_result'" | hbase shell -n
```

```bash
/usr/local/spark/bin/spark-sql -e "DROP TABLE IF EXISTS experiment.airline_success_result;"
```

```bash
rm -rf /root/storage_step3/out /root/storage_step3/output_local
```

---

## 1. 编译

```bash
rm -rf /root/storage_step3/out && mkdir -p /root/storage_step3/out && javac -encoding UTF-8 -source 1.7 -target 1.7 -d /root/storage_step3/out /root/storage_step3/src/com/college/experiment/storage/ResultRecord.java /root/storage_step3/src/com/college/experiment/storage/ResultRecordParser.java /root/storage_step3/src/com/college/experiment/storage/HdfsCli.java /root/storage_step3/src/com/college/experiment/storage/ResultStorageJob.java /root/storage_step3/src/com/college/experiment/storage/LocalStorageDemo.java
```

验证：

```bash
ls /root/storage_step3/out/com/college/experiment/storage/
```

---

## 2. 核心功能：HDFS 存储

### 2.1 确认 HDFS 已启动

```bash
jps
```

应看到 NameNode、DataNode。没有则 `start-dfs.sh`。

### 2.2 执行

```bash
java -cp /root/storage_step3/out com.college.experiment.storage.ResultStorageJob /root/module2-kafka-consumer/output/aggregation_result.csv /experiment/airline_result
```

### 2.3 验证（截屏用）

```bash
hdfs dfs -ls -R /experiment/airline_result/
```

```bash
hdfs dfs -cat /experiment/airline_result/_storage_manifest.txt
```

```bash
hdfs dfs -cat /experiment/airline_result/dt=2018-08-30/hour=09/part-00000.tsv | head -10
```

---

## 3. 加分项1：HBase

### 3.1 确认 HBase 已启动

```bash
jps
```

应看到 HMaster、HRegionServer。没有则 `start-hbase.sh`。

### 3.2 编译 HBase 模块

```bash
javac -encoding UTF-8 -source 1.7 -target 1.7 -d /root/storage_step3/out -cp "/root/storage_step3/out:$(find /usr/local/hbase-1.2.6/lib -name '*.jar' | tr '\n' ':')" /root/storage_step3/src/com/college/experiment/storage/HBaseStorageJob.java
```

### 3.3 建表 + 写数据 + 验证

```bash
echo "create 'airline_success_result', 'cf'" | hbase shell -n
```

```bash
java -cp "/root/storage_step3/out:$(find /usr/local/hbase-1.2.6/lib -name '*.jar' | tr '\n' ':')" com.college.experiment.storage.HBaseStorageJob /root/module2-kafka-consumer/output/aggregation_result.csv airline_success_result localhost:2181
```

```bash
echo "scan 'airline_success_result', {LIMIT => 5}" | hbase shell -n
```

```bash
echo "count 'airline_success_result'" | hbase shell -n
```

---

## 4. 加分项2：Hive

### 4.1 建表

```bash
/usr/local/spark/bin/spark-sql -f /root/storage_step3/hive/create_result_table.sql
```

### 4.2 验证（截屏用）

```bash
/usr/local/spark/bin/spark-sql -e "SELECT * FROM experiment.airline_success_result LIMIT 10;"
```

```bash
/usr/local/spark/bin/spark-sql -e "SELECT airline_code, SUM(success_count) as total FROM experiment.airline_success_result GROUP BY airline_code ORDER BY total DESC LIMIT 10;"
```

```bash
/usr/local/spark/bin/spark-sql -e "SELECT dt, hour, SUM(success_count) as total FROM experiment.airline_success_result GROUP BY dt, hour ORDER BY dt, hour;"
```

---

## 5. 截图清单（共7张）

| 编号 | 截图内容 | 命令 |
|------|----------|------|
| 1 | HDFS 目录结构 | `hdfs dfs -ls -R /experiment/airline_result/` |
| 2 | HDFS 存储清单 | `hdfs dfs -cat /experiment/airline_result/_storage_manifest.txt` |
| 3 | HDFS 分区数据样例 | `hdfs dfs -cat /experiment/airline_result/dt=2018-08-30/hour=09/part-00000.tsv \| head -10` |
| 4 | HBase scan 前5条 | `echo "scan 'airline_success_result', {LIMIT => 5}" \| hbase shell -n` |
| 5 | HBase 行数统计 | `echo "count 'airline_success_result'" \| hbase shell -n` |
| 6 | Hive TOP 10 航司 | `/usr/local/spark/bin/spark-sql -e "SELECT airline_code, SUM(success_count) as total FROM experiment.airline_success_result GROUP BY airline_code ORDER BY total DESC LIMIT 10;"` |
| 7 | Hive 每小时统计 | `/usr/local/spark/bin/spark-sql -e "SELECT dt, hour, SUM(success_count) FROM experiment.airline_success_result GROUP BY dt, hour ORDER BY dt, hour;"` |

---

## 6. 报告模板

### 分工说明

> 本人（xxx）负责大数据流水线的**结果数据存储层（Module 3）**。工作包括：
> 1. 将步骤2的聚合结果按 dt=日期/hour=小时 写入 HDFS，采用 Hive 兼容分区目录结构
> 2. 实现输入数据的解析、校验和去重逻辑
> 3. 扩展实现 HBase 存储方案，设计 RowKey 为 `日期_小时_航司` 的表结构
> 4. 设计 Hive 外部表，支持 SQL 查询分析
> 5. 生成存储清单文件追踪数据写入情况

### 核心技术点

**HDFS 分区存储：** 两级分区 dt=日期/hour=小时，每个分区内只存 airlineCode 和 successCount。分区字段从目录名自动解析（Hive 标准格式），支持分区裁剪查询。

**HBase 表设计（加分项）：** 表名 airline_success_result，列族 cf。RowKey = `{日期}_{小时}_{航司}`，支持点查 GET、范围 SCAN、前缀过滤。

**Hive 外部表（加分项）：** 外部表挂载 HDFS 分区目录，DROP TABLE 不删数据。MSCK REPAIR TABLE 自动发现新分区，可用 SQL 做 TOP N、GROUP BY 等分析。

### 收获与体会

> 通过本次实验，我深入理解了大数据体系中数据存储层的设计思路。HDFS 的分区目录设计让海量数据的组织更加有序，HBase 的 RowKey 设计直接影响查询效率，而 Hive 外部表则将存储和查询解耦，使同一份数据可被多种工具访问。在实现过程中，我处理了 Java 7 兼容性、数据去重、异常行过滤等实际问题，对大数据的工程实践有了更直观的认识。

---

## 7. 常见问题

| 问题 | 解决 |
|------|------|
| javac 找不到 | `find / -name "javac" 2>/dev/null` 找到后用完整路径替换 javac |
| hdfs 找不到 | `export PATH=$PATH:/usr/local/hadoop/bin` |
| HBase 编译报 class not found | 检查 `/usr/local/hbase-1.2.6` 路径是否正确 |
| HBase shell 连接超时 | 没启动 HBase：`start-hbase.sh` |
| Hive 报 Table not found | 先执行 `/usr/local/spark/bin/spark-sql -e "MSCK REPAIR TABLE experiment.airline_success_result;"` |

