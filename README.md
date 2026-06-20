# 任务四：聚合结果前端展示框架

这个目录用于完成实验要求中的第 4 部分：将聚合后的结果通过简单前端网页展示。当前页面已经接入第二部分生成的真实聚合结果 `data/aggregation_result.csv`，后续也可以替换为 MySQL 查询接口。

## 页面结构

- `index.html`：前端页面入口。
- `styles.css`：视觉样式与响应式布局。
- `app.js`：筛选、图表、指标卡、表格与 CSV 导出逻辑。
- `data/aggregation_result.csv`：第二部分 Kafka 消费聚合后的结果文件。
- `mysql_schema.sql`：可选的 MySQL 落库表结构和查询示例。

## 已实现的展示逻辑

- 数据链路说明：展示 `Kafka 采集 -> Consumer 聚合 -> CSV 结果文件 -> 前端展示`。
- 数据质量校验：展示日期范围、小时覆盖、无效记录数和聚合粒度。
- 多维筛选：支持按日期、小时、航空公司筛选。
- Top N 排行：支持 Top 5、Top 10、Top 12、Top 20 航司排行。
- 表格分页：支持每页 25、50、100、200 条，避免一次性渲染全部明细。
- CSV 导出：导出当前筛选条件下的聚合结果。

## 数据字段约定

前端目前按下面 4 个字段展示，与实验聚合结果保持一致：

```text
statDate,statHour,airlineCode,successCount
2026-05-29,13,CA,102
```

字段含义：

- `statDate`：统计日期。
- `statHour`：统计小时。
- `airlineCode`：航空公司代码。
- `successCount`：该小时内成功预订数量。

## 后续接入 MySQL 的方式

1. 将 Spark/MapReduce 得到的聚合结果写入 `airline_booking_agg` 表。
2. 后端提供一个查询接口，例如 `/api/airline-agg?date=2026-05-29&airline=all`。
3. 在 `app.js` 中把 `loadRows()` 的 CSV 读取逻辑替换为接口请求即可。

推荐接口返回格式：

```json
[
  {
    "statDate": "2026-05-29",
    "statHour": "13",
    "airlineCode": "CA",
    "successCount": 102
  }
]
```

## 运行方式

因为页面需要通过 `fetch` 读取本地 CSV 文件，建议在该目录启动本地静态服务，不建议直接双击 `index.html`。

```powershell
cd task4-frontend-dashboard
python -m http.server 8080
```

然后访问：

```text
http://localhost:8080
```

当前 Codex 已使用 `8094` 端口预览：

```text
http://127.0.0.1:8094
```
