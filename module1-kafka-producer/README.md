# 模块1：Kafka 生产者 / 模拟数据采集

用于读取实验原始日志文件，并把每一行日志作为一条 Kafka 消息发送到指定 topic，供模块2继续消费、解析和聚合。

## 1. 模块定位

实验要求中，模块1需要“编程实现 Kafka 生产者，模拟数据采集的过程，向指定 topic 发送数据”。本模块只负责采集与发送，不在生产者中做聚合，避免和模块2职责混淆。

数据发送方式：

```text
experiment_data_sample.txt / kafka_data.txt（课程提供的实验数据）
        ↓
AirlineLogProducer
        ↓
Kafka topic: airline_log_topic
        ↓
模块2...
```

## 2. 原始数据格式

本模块发送的 message value 保持原始日志行不变。样例：

```text
VA.P2594,ITARES,20180830,19,19:45:37:470,,,1,MU:success;MU:success;
VA.P3928,ITARES,20180830,19,19:45:37:482,,,1,CZ:success;CZ:success;CZ:success;
VA.P4424,ITARES,20180830,19,19:45:37:511,,,1,CA:success;CA:success;
```

字段约定如下：

| 位置 | 字段 | 说明 |
|---|---|---|
| 1 | 分组/包日志标识 | 如 `VA.P2594` |
| 2 | 日志类型 | `ITARES` 表示查询结果，`ITAREQ` 表示查询请求 |
| 3 | 日期 | 如 `20180830` |
| 4 | 小时 | 如 `19` |
| 5 | 具体时间 | 如 `19:45:37:470` |
| 后续字段 | 请求参数或结果字段 | `ITARES` 行尾部包含 `航空公司代码:success;` |

模块2建议只统计 `ITARES` 类型，并从行尾解析 `CA:success;`、`CZ:success;` 这类片段，按 `日期 + 小时 + 航空公司代码` 统计成功预订数量。

## 3. 目录结构

```text
module1-kafka-producer/
  README.md
  pom.xml
  config/
    producer.properties
  data/
    experiment_data_sample.txt
    kafka_data.txt
  src/main/java/com/college/experiment/producer/
    AirlineLogProducer.java
  bin/
    build.sh
    run_producer.sh
```

## 4. Kafka 准备

创建 topic：

```bash
$KAFKA_HOME/bin/kafka-topics.sh --create \
  --zookeeper localhost:2181 \
  --replication-factor 1 \
  --partitions 1 \
  --topic airline_log_topic
```

查看 topic：

```bash
$KAFKA_HOME/bin/kafka-topics.sh --list --zookeeper localhost:2181
```

## 5. 修改配置

编辑 `config/producer.properties`：

```properties
bootstrap.servers=localhost:9092
topic=airline_log_topic
input.file=data/experiment_data_sample.txt
send.interval.ms=200
loop.count=1
```

常用参数说明：

| 参数 | 说明 |
|---|---|
| `bootstrap.servers` | Kafka broker 地址 |
| `topic` | 发送目标 topic，需要和模块2保持一致 |
| `input.file` | 原始日志文件路径 |
| `send.interval.ms` | 每条消息之间的间隔，用于模拟实时采集 |
| `loop.count` | 重复发送整个文件的次数 |
| `dry.run` | 设置为 `true` 时只打印，不连接 Kafka |

## 6. 编译

方式一：有 Maven 时使用：

```bash
sh bin/build.sh
```

方式二：没有 Maven 时，设置 `KAFKA_HOME` 后使用 Kafka 自带 jar 编译：

```bash
export KAFKA_HOME=/path/to/kafka
sh bin/build.sh
```

编译成功后会生成：

```text
target/module1-kafka-producer-1.0.0.jar
```

## 7. 运行生产者

```bash
sh bin/run_producer.sh
```

也可以临时覆盖配置：

```bash
sh bin/run_producer.sh \
  --bootstrap.servers localhost:9092 \
  --topic airline_log_topic \
  --input.file data/experiment_data_sample.txt \
  --send.interval.ms 100
```

调试时可以先不连接 Kafka，只看读取和发送内容：

```bash
sh bin/run_producer.sh --dry.run true
```

## 8. 模块2对接说明

模块2消费 `airline_log_topic` 后，建议输出聚合结果为固定 4 列：

```text
statDate,statHour,airlineCode,successCount
```

示例：

```text
2018-08-30,19,CA,5
2018-08-30,19,CZ,3
2018-08-30,19,MU,2
```


## 9. 验收建议

1. 设置 `dry.run=true`，确认程序能逐行读取数据。
2. 创建 Kafka topic `airline_log_topic`。
3. 运行生产者，观察控制台输出的 partition 和 offset。
4. 用 Kafka console consumer 查看消息是否进入 topic：

```bash
$KAFKA_HOME/bin/kafka-console-consumer.sh \
  --zookeeper localhost:2181 \
  --topic airline_log_topic \
  --from-beginning
```

5. 模块2从 `airline_log_topic` 消费原始日志，并按第 8 节格式输出聚合结果。


