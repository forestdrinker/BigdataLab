# 大数据采集分析与可视化实验

本项目实现了一个完整的大数据实验流程：使用 Kafka 模拟采集航空 GDS 日志，消费并聚合 `ITARES` 日志中的成功预订记录，将聚合结果落地到 HDFS/Hive/HBase，并通过前端网页展示聚合结果。

## 实验链路

```text
原始航空日志
  -> module1-kafka-producer
  -> Kafka topic: airline_log_topic
  -> module2-kafka-consumer
  -> output/aggregation_result.csv
  -> storage_step3
  -> HDFS / Hive / HBase
  -> task4-frontend-dashboard
```

## 目录说明

```text
BigData/
├── 任务要求.txt
├── README.md
├── module1-kafka-producer/       # 任务一：Kafka 生产者，模拟日志采集
├── module2-kafka-consumer/       # 任务二：Kafka 消费者，解析并聚合日志
├── storage_step3/                # 任务三：聚合结果存储到 HDFS/Hive/HBase
└── task4-frontend-dashboard/     # 任务四：前端可视化展示
```

## 数据口径

本实验统计 `ITARES` 类型日志中形如 `CA:success;` 的成功预订记录。

聚合维度：

- `statDate`：统计日期
- `statHour`：统计小时
- `airlineCode`：航空公司代码
- `successCount`：该日期、小时、航司下的成功预订数量

聚合结果格式：

```csv
statDate,statHour,airlineCode,successCount
2018-08-30,00,CA,8622
2018-08-30,00,CZ,9356
```

当前已生成结果：

- 聚合记录数：`3,203`
- 成功预订总量：`2,145,511`
- 日期范围：`2018-08-30`
- 小时覆盖：`00:00 ~ 23:00`
- 航司数量：`198`

## 模块一：Kafka 生产者

目录：

```text
module1-kafka-producer/
```

作用：读取 `data/kafka_data.txt` 或小样本 `data/experiment_data_sample.txt`，逐行发送到 Kafka topic。

配置文件：

```text
module1-kafka-producer/config/producer.properties
```

运行方式：

```bash
cd module1-kafka-producer
sh bin/build.sh
sh bin/run_producer.sh
```

调试时可使用 `dry.run=true`，只打印消息，不连接 Kafka。

## 模块二：Kafka 消费与聚合

目录：

```text
module2-kafka-consumer/
```

作用：消费 `airline_log_topic` 中的原始日志，只处理 `ITARES` 类型，使用正则提取 `航空公司代码:success;`，按日期、小时、航司聚合。

输出文件：

```text
module2-kafka-consumer/output/aggregation_result.csv
```

运行方式：

```bash
cd module2-kafka-consumer
sh bin/build.sh
sh bin/run_consumer.sh
```

## 模块三：结果存储

目录：

```text
storage_step3/
```

作用：读取模块二输出的 `aggregation_result.csv`，按 `dt=日期/hour=小时` 写入 HDFS 分区目录，并提供 Hive 外部表和 HBase 存储方案。

HDFS 输出结构示例：

```text
/experiment/airline_result/
  _storage_manifest.txt
  dt=2018-08-30/
    hour=00/
      part-00000.tsv
```

本地演示：

```bash
cd storage_step3
sh bin/build.sh
sh bin/run_local_demo.sh ../module2-kafka-consumer/output/aggregation_result.csv
```

HDFS 写入：

```bash
cd storage_step3
sh bin/run_hdfs_storage.sh ../module2-kafka-consumer/output/aggregation_result.csv /experiment/airline_result
```

Hive 建表：

```bash
hive -f storage_step3/hive/create_result_table.sql
```

## 模块四：前端可视化展示

目录：

```text
task4-frontend-dashboard/
```

页面已接入真实聚合结果：

```text
task4-frontend-dashboard/data/aggregation_result.csv
```

展示功能：

- 数据链路说明：Kafka 采集 -> Consumer 聚合 -> CSV 结果文件 -> 前端展示
- 数据质量校验：日期范围、小时覆盖、无效记录、聚合粒度
- KPI 总览：成功预订总量、覆盖航司数量、峰值小时、聚合记录数
- 小时趋势图
- Top N 航司排行
- 航司筛选后的贡献率、排名、峰谷时段和波动分析
- 聚合明细表分页
- 当前筛选结果 CSV 导出

运行方式：

```bash
cd task4-frontend-dashboard
python -m http.server 8094
```

访问：

```text
http://127.0.0.1:8094/
```

## MySQL 可选方案

任务四中也提供了 MySQL 表结构：

```text
task4-frontend-dashboard/mysql_schema.sql
```

可将聚合结果写入 MySQL，再由后端接口查询并返回 JSON 给前端。当前实验展示阶段使用 CSV 静态读取，便于课堂演示和本地运行。

## 提交说明

已清理内容：

- 删除编译产物：`out/`、`target/`
- 删除系统临时文件：`.DS_Store`
- 删除重复的大体积原始数据文件，仅保留 `module1-kafka-producer/data/kafka_data.txt`
- 删除带个人本机路径的临时处理类

GitHub 提交说明：

- `module1-kafka-producer/data/kafka_data.txt` 为完整原始数据，单文件超过 GitHub 100MB 限制，已加入 `.gitignore`，本地保留但不上传。
- 仓库中保留 `module1-kafka-producer/data/experiment_data_sample.txt` 作为运行样例。
- 第二部分已经生成的聚合结果 `module2-kafka-consumer/output/aggregation_result.csv` 会上传，用于第三、第四部分展示。

保留内容：

- 各模块源码、配置、脚本和 README
- 小样本数据与完整原始日志
- 第二部分生成的聚合结果
- 第四部分前端展示所需 CSV 数据
- 前端 MySQL 可选建表脚本

## 报告分工建议

- 任务一：说明 Kafka 生产者如何读取原始日志并发送到 topic。
- 任务二：说明消费者如何解析 `ITARES` 日志并按小时、航司聚合成功预订量。
- 任务三：说明 HDFS 分区目录、Hive 外部表、HBase RowKey 设计。
- 任务四：说明前端如何展示聚合结果、如何做筛选、质量校验和可视化分析。
