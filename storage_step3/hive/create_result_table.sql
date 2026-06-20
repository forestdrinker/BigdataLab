-- ============================================================
-- Hive 外部表创建脚本 - Module 3 存储模块 (额外加分项)
-- ============================================================
-- 前置条件：
--   1. HDFS 上已存在分区目录结构 (由 ResultStorageJob 生成)
--   2. 目录结构: /experiment/airline_result/dt=YYYY-MM-DD/hour=HH/
--   3. 分区文件内容: airline_code\tsuccess_count (TSV格式)
--
-- 使用方法：
--   hive -f create_result_table.sql
--   或在 Hive CLI / Beeline 中逐条执行
-- ============================================================

-- 1. 创建数据库（可选）
CREATE DATABASE IF NOT EXISTS experiment;
USE experiment;

-- 2. 创建外部表
--    表名: airline_success_result
--    分区字段: dt (日期), hour (小时)
--    数据字段: airline_code (航空公司代码), success_count (成功预订数)
--    分隔符: 制表符 '\t'
--    存储格式: TEXTFILE
--    外部表位置: HDFS 上的分区根目录
DROP TABLE IF EXISTS airline_success_result;

CREATE EXTERNAL TABLE IF NOT EXISTS airline_success_result (
    airline_code   STRING  COMMENT '航空公司代码',
    success_count  BIGINT  COMMENT '成功预订数量'
)
PARTITIONED BY (
    dt    STRING  COMMENT '统计日期，格式 yyyy-MM-dd',
    hour  STRING  COMMENT '统计小时，格式 HH (00-23)'
)
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY '\t'
    LINES TERMINATED BY '\n'
STORED AS TEXTFILE
LOCATION '/experiment/airline_result';

-- 3. 自动修复分区（扫描 HDFS 目录，添加所有匹配的分区）
MSCK REPAIR TABLE airline_success_result;

-- 4. 查看表结构
DESCRIBE FORMATTED airline_success_result;

-- 5. 查看分区列表
SHOW PARTITIONS airline_success_result;

-- ============================================================
-- 示例查询
-- ============================================================

-- 查询前10条（全表）
SELECT * FROM airline_success_result LIMIT 10;

-- 查询某天某小时的数据
SELECT airline_code, success_count
FROM airline_success_result
WHERE dt = '2018-08-30' AND hour = '09'
ORDER BY success_count DESC;

-- 查询某航司在所有时段的数据
SELECT dt, hour, success_count
FROM airline_success_result
WHERE airline_code = 'CA'
ORDER BY dt, hour;

-- 查询某天内每小时的总预订量
SELECT hour, SUM(success_count) AS total_success
FROM airline_success_result
WHERE dt = '2018-08-30'
GROUP BY hour
ORDER BY hour;

-- 查询某天内预订量 Top 10 航司
SELECT airline_code, SUM(success_count) AS total_success
FROM airline_success_result
WHERE dt = '2018-08-30'
GROUP BY airline_code
ORDER BY total_success DESC
LIMIT 10;

-- 查询每小时的预订总量（全时段）
SELECT dt, hour, SUM(success_count) AS total_success
FROM airline_success_result
GROUP BY dt, hour
ORDER BY dt, hour;
