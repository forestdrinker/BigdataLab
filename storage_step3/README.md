# 步骤3：结果存储模块 (HDFS / HBase / Hive)

## 我的分工

本人负责大数据流水线中的**结果存储层**（实验要求第3步），将步骤2的聚合结果稳定地存储到 HDFS 文件系统中，并按日期和小时做分区组织。同时扩展实现了 HBase 存储方案和 Hive 外部表方案，以获得额外加分。

## 项目结构

```
storage_step3/
├── pom.xml                          # Maven 构建配置 (Java 7, Hadoop 2.6, HBase 1.2)
├── README.md                        # 本文档
├── bin/                             # 编译和运行脚本
│   ├── build.sh / build.bat         # 编译脚本 (Linux / Windows)
│   ├── run_local_demo.sh / .bat     # 本地演示（无需 Hadoop 集群）
│   ├── run_hdfs_storage.sh          # HDFS 存储（需 Hadoop 集群）
│   ├── run_hbase_storage.sh         # HBase 存储（需 HBase 集群，额外加分）
│   └── run_pipeline.sh              # 完整流水线（数据聚合→HDFS→Hive）
├── hive/                            # Hive 相关脚本 (额外加分)
│   ├── create_result_table.sql      # Hive 外部表建表语句
│   └── add_partitions.sql           # 分区管理脚本
├── hbase/                           # HBase 相关脚本 (额外加分)
│   └── create_airline_table.txt     # HBase Shell 建表命令
└── src/com/college/experiment/storage/
    ├── ResultRecord.java            # 数据模型
    ├── ResultRecordParser.java      # 输入解析器 (CSV/TSV)
    ├── HdfsCli.java                 # HDFS 命令行工具封装
    ├── ResultStorageJob.java        # HDFS 存储主程序 ★
    ├── HBaseStorageJob.java         # HBase 存储主程序 ★ (额外加分)
    └── LocalStorageDemo.java        # 本地演示（无需集群）
```

## 数据流设计

```
步骤2输出 (aggregation_result.csv)
  statDate,statHour,airlineCode,successCount
  2018-08-30,00,CA,8622
  2018-08-30,00,CZ,9356
  ...
     │
     ├──→ ResultStorageJob  ──→  HDFS 分区目录
     │    (HDFS 存储)             /experiment/airline_result/
     │                            ├── _storage_manifest.txt
     │                            ├── dt=2018-08-30/
     │                            │   ├── hour=00/part-00000.tsv
     │                            │   ├── hour=01/part-00000.tsv
     │                            │   └── ...
     │                            └── ...
     │
     ├──→ HBaseStorageJob   ──→  HBase 表 (额外加分)
     │    (HBase 存储)            RowKey: {date}_{hour}_{airline}
     │                            cf:statDate, cf:statHour,
     │                            cf:airlineCode, cf:successCount
     │
     └──→ Hive 外部表       ──→  SQL 查询接口 (额外加分)
          (Hive 查询)            CREATE EXTERNAL TABLE ...
                                 MSCK REPAIR TABLE ...
```

## 快速开始

### 1. 在 Windows 上测试（无需 Hadoop）

这是推荐的第一步，在本地验证代码逻辑和分区设计的正确性：

```cmd
:: 编译
bin\build.bat

:: 运行本地演示 (使用 Module 2 已生成的聚合结果)
bin\run_local_demo.bat ..\module2-kafka-consumer\module2-kafka-consumer\output\aggregation_result.csv
```

运行后在 `output_local/` 目录查看分区结构，可以直接截图用于实验报告。

### 2. 在 Hadoop VM 上运行（完整功能）

```bash
# 编译
chmod +x bin/*.sh
./bin/build.sh

# HDFS 存储
./bin/run_hdfs_storage.sh \
    ../module2-kafka-consumer/output/aggregation_result.csv \
    /experiment/airline_result

# HBase 存储（额外加分）
# 先创建表：
hbase shell hbase/create_airline_table.txt
# 再写入数据：
./bin/run_hbase_storage.sh \
    ../module2-kafka-consumer/output/aggregation_result.csv

# Hive 建表（额外加分）
hive -f hive/create_result_table.sql
```

### 3. 完整流水线（一键运行）

```bash
./bin/run_pipeline.sh ../module1-kafka-producer/data/kafka_data.txt /experiment/airline_result
```

## HDFS 存储设计说明

### 分区策略

采用 Hive 兼容的两级分区：`dt=日期/hour=小时`

- **第一级分区**: `dt=yyyy-MM-dd` （统计日期）
- **第二级分区**: `hour=HH` （统计小时，00-23）

### 分区目录内部

每个分区目录内只保存两列数据（`airlineCode` 和 `successCount`），用制表符分隔：

```
CA	8622
CZ	9356
MU	8234
```

分区字段（`dt`, `hour`）本身不存入数据文件，由 Hive 从目录名中自动解析。

### 设计优势

| 维度 | 说明 |
|------|------|
| **分区裁剪** | 查询特定日期/小时时，Hive 只扫描对应分区目录 |
| **可扩展性** | 日积月累的数据按天+小时组织，避免单目录文件过万 |
| **Hive 兼容** | 目录命名 `dt=xxx/hour=xxx` 是 Hive 标准分区格式 |
| **原子写入** | 每个分区独立写入，互不影响 |
| **清单追踪** | `_storage_manifest.txt` 记录每次存储的元数据 |

## HBase 表设计说明 (额外加分)

### 表结构

| 属性 | 值 |
|------|-----|
| 表名 | `experiment:airline_success_result` |
| RowKey | `{statDate}_{statHour}_{airlineCode}` |
| 列族 | `cf` |
| 列 | `cf:statDate`, `cf:statHour`, `cf:airlineCode`, `cf:successCount` |

### RowKey 设计

```
2018-08-30_00_CA
2018-08-30_00_CZ
2018-08-30_01_CA
...
```

按字典序排列，天然支持：
- **点查**: `get '2018-08-30_09_CA'` 直接获取 CA 在 8月30日9时的数据
- **范围扫描**: `scan '2018-08-30_00', '2018-08-30_09'` 扫描这一天 0-9 时的数据
- **前缀扫描**: 查询某天所有航司 `ROWPREFIXFILTER => '2018-08-30'`

## Hive 外部表设计说明 (额外加分)

### 表结构

```sql
CREATE EXTERNAL TABLE airline_success_result (
    airline_code   STRING  COMMENT '航空公司代码',
    success_count  BIGINT  COMMENT '成功预订数量'
)
PARTITIONED BY (
    dt    STRING  COMMENT '统计日期 yyyy-MM-dd',
    hour  STRING  COMMENT '统计小时 HH'
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
LOCATION '/experiment/airline_result';
```

### 为什么不把数据存在 Hive 内部表

使用**外部表**而非内部表的好处：
1. HDFS 上的数据由 ResultStorageJob 写入，与 Hive 解耦
2. 删除 Hive 表不会删除 HDFS 数据，更安全
3. 可以同时被 MapReduce、Spark 等其他组件读取
4. 新数据到来后 `MSCK REPAIR TABLE` 即可自动发现新分区

## 输入格式约定

本模块接收步骤2输出的聚合结果文件，每行 4 列：

```csv
statDate,statHour,airlineCode,successCount
2018-08-30,00,CA,8622
2018-08-30,00,CZ,9356
```

支持逗号分隔和制表符分隔两种格式。解析时自动跳过空行、注释行（`#` 开头）和标题行。

## 异常处理

| 异常情况 | 处理方式 |
|----------|----------|
| 空行 | 跳过 |
| 注释行 (`#` 开头) | 跳过 |
| 标题行 (`statDate...`) | 跳过 |
| 列数不足 4 列 | 打印警告并跳过 |
| `successCount` 非数字 | 打印警告并跳过 |
| 重复行（相同 date+hour+airline） | 保留 count 最大的一条 |
| 输入文件不存在 | 程序退出并报错 |
| HDFS 命令失败 | 打印完整错误信息并退出 |
| 临时文件 | finally 块确保清理 |

## 环境兼容性

| 组件 | 支持版本 |
|------|----------|
| JDK | 1.7.0_261+ |
| Hadoop | 2.6.5+ |
| HBase | 1.2.6+ |
| Hive | 1.2.x+ |
| 操作系统 | Linux (VM) / Windows (开发测试) |
| 编码 | UTF-8 |

## 报告素材

运行以下命令可以获得实验报告所需的内容：

```bash
# 本地演示 - 查看分区目录结构（截图）
./bin/run_local_demo.sh ../module2-kafka-consumer/output/aggregation_result.csv

# 查看生成的分区结构
find output_local -type f

# HDFS 查看存储结果
hdfs dfs -ls -R /experiment/airline_result/
hdfs dfs -cat /experiment/airline_result/_storage_manifest.txt

# Hive 查询验证
hive -e "SELECT * FROM experiment.airline_success_result LIMIT 10;"
hive -e "SELECT dt, hour, SUM(success_count) FROM experiment.airline_success_result GROUP BY dt, hour ORDER BY dt, hour;"
hive -e "SELECT airline_code, SUM(success_count) as t FROM experiment.airline_success_result GROUP BY airline_code ORDER BY t DESC LIMIT 10;"

# HBase 验证
echo "scan 'experiment:airline_success_result', {LIMIT => 5}" | hbase shell
echo "count 'experiment:airline_success_result'" | hbase shell
```

## 报告中可以这样描述

> 本人负责大数据流水线的**结果数据存储层设计与实现**。工作内容包括：
> 1. 设计了 HDFS 上按 `dt=日期/hour=小时` 的 Hive 兼容分区目录结构
> 2. 实现了步骤2聚合结果的解析、校验、去重和分区化写入
> 3. 扩展实现了 HBase 存储方案，设计了以 `日期_小时_航司` 为 RowKey 的表结构，支持高效的点查和范围扫描
> 4. 设计了 Hive 外部表，使得存储到 HDFS 的数据可直接通过 SQL 查询
> 5. 生成了存储清单文件 `_storage_manifest.txt`，便于数据管理和报告验收
> 6. 提供了本地演示模式，可在 Windows 开发机上验证完整逻辑

