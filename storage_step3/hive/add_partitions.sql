-- ============================================================
-- Hive 手动分区管理脚本
-- ============================================================
-- 如果 MSCK REPAIR TABLE 没有自动发现分区，
-- 可以手动按日期+小时添加分区。
-- ============================================================

USE experiment;

-- 方法1: 自动修复所有分区（推荐）
MSCK REPAIR TABLE airline_success_result;

-- 方法2: 手动逐分区添加（当日期数据量很大时更可控）
-- ALTER TABLE airline_success_result ADD PARTITION (dt='2018-08-30', hour='00');
-- ALTER TABLE airline_success_result ADD PARTITION (dt='2018-08-30', hour='01');
-- ALTER TABLE airline_success_result ADD PARTITION (dt='2018-08-30', hour='02');
-- ... 依此类推

-- 方法3: 批量添加某天的所有小时分区
-- ALTER TABLE airline_success_result ADD
--   PARTITION (dt='2018-08-30', hour='00') LOCATION '/experiment/airline_result/dt=2018-08-30/hour=00'
--   PARTITION (dt='2018-08-30', hour='01') LOCATION '/experiment/airline_result/dt=2018-08-30/hour=01'
-- ;

-- 查看当前所有分区
SHOW PARTITIONS airline_success_result;

-- 查看某分区的数据
-- SELECT * FROM airline_success_result WHERE dt='2018-08-30' AND hour='09' LIMIT 10;

-- 删除某分区（如果需要重新加载）
-- ALTER TABLE airline_success_result DROP PARTITION (dt='2018-08-30', hour='00');
