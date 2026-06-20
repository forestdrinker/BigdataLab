# 模块2：Kafka 消费者 / 数据聚合统计

用于消费 `airline_log_topic` 中的原始日志消息，解析 ITARES 记录，按日期+小时+航空公司维度统计成功预订数量。

## 1. 模块定位

本模块负责从 Kafka topic 消费数据，解析并聚合统计。

```text
Kafka topic: airline_log_topic
        ↓
AirlineLogConsumer
        ↓
解析 ITARES 记录 → 统计成功预订 → output/aggregation_result.csv
```

## 2. 数据处理逻辑

### 输入数据格式
每条消息的 value 为原始日志行：
```text
VA.P2594,ITARES,20180830,19,19:45:37:470,,,1,MU:success;MU:success;
```

### 处理规则
1. **只处理 `ITARES` 类型**的日志，忽略 `ITAREQ` 请求日志
2. **从行尾解析成功记录**：使用正则匹配 `航空公司代码:success;` 模式
3. **聚合维度**：日期（格式化为 `yyyy-MM-dd`）+ 小时 + 航空公司代码

### 输出格式
```text
statDate,statHour,airlineCode,successCount
2018-08-30,19,CA,5
2018-08-30,19,CZ,3
2018-08-30,19,MU,2
```

## 3. 目录结构

```text
module2-kafka-consumer/
  README.md
  pom.xml
  config/
    consumer.properties
  src/main/java/com/college/experiment/consumer/
    AirlineLogConsumer.java
  bin/
    build.sh
    run_consumer.sh
  output/
    aggregation_result.csv
```

## 4. 配置说明

编辑 `config/consumer.properties`：

```properties
bootstrap.servers=localhost:9092
topic=airline_log_topic
group.id=airline-log-consumer-group
output.file=output/aggregation_result.csv
poll.timeout.ms=1000
max.messages=0
idle.timeout.ms=30000
console.output=true
```

| 参数 | 说明 |
|---|---|
| `bootstrap.servers` | Kafka broker 地址 |
| `topic` | 消费的 topic 名称 |
| `group.id` | 消费者组 ID |
| `output.file` | 聚合结果输出文件路径 |
| `poll.timeout.ms` | 每次 poll 的超时时间（毫秒） |
| `max.messages` | 最大消费消息数（0 表示不限） |
| `idle.timeout.ms` | 空闲超时时间，无消息时自动退出（毫秒） |
| `console.output` | 是否在控制台输出处理进度 |

## 5. 编译

```bash
sh bin/build.sh
```

## 6. 运行消费者

```bash
sh bin/run_consumer.sh
```

或使用配置文件：

```bash
sh bin/run_consumer.sh --config config/consumer.properties
```

临时覆盖配置：

```bash
sh bin/run_consumer.sh \
  --bootstrap.servers localhost:9092 \
  --topic airline_log_topic \
  --output.file output/my_result.csv
```

## 7. 运行流程

1. **启动 Kafka**：确保 Kafka 服务正常运行
2. **启动模块2消费者**：先启动消费者等待消息
3. **启动模块1生产者**：发送数据到 topic
4. **查看结果**：消费者会自动统计并输出到 CSV 文件

## 8. 模块协同说明

| 步骤 | 模块 | 操作 |
|---|---|---|
| 1 | - | 创建 Kafka topic: `airline_log_topic` |
| 2 | 模块2 | 启动消费者，等待消息 |
| 3 | 模块1 | 启动生产者，发送数据 |
| 4 | 模块2 | 消费数据并输出聚合结果 |

## 9. 验收建议

1. 确认 Kafka topic `airline_log_topic` 已创建
2. 先启动模块2消费者
3. 启动模块1生产者发送数据
4. 观察消费者控制台输出的处理进度
5. 检查 `output/aggregation_result.csv` 文件是否生成正确