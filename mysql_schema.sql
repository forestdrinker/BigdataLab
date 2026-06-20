CREATE DATABASE IF NOT EXISTS airline_lab DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;

USE airline_lab;

CREATE TABLE IF NOT EXISTS airline_booking_agg (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  stat_date DATE NOT NULL COMMENT '统计日期',
  stat_hour TINYINT NOT NULL COMMENT '统计小时，0-23',
  airline_code VARCHAR(8) NOT NULL COMMENT '航空公司代码，例如 CA、CZ、MU',
  success_count INT NOT NULL DEFAULT 0 COMMENT '成功预订数量',
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  UNIQUE KEY uk_date_hour_airline (stat_date, stat_hour, airline_code),
  KEY idx_stat_date (stat_date),
  KEY idx_airline_code (airline_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='航空预订成功量小时级聚合结果';

INSERT INTO airline_booking_agg (stat_date, stat_hour, airline_code, success_count)
VALUES
  ('2026-05-29', 8, 'CA', 68),
  ('2026-05-29', 8, 'CZ', 54),
  ('2026-05-29', 8, 'MU', 47),
  ('2026-05-29', 9, 'CA', 92),
  ('2026-05-29', 9, 'CZ', 84),
  ('2026-05-29', 9, 'MU', 71)
ON DUPLICATE KEY UPDATE success_count = VALUES(success_count);

SELECT
  stat_date AS statDate,
  LPAD(stat_hour, 2, '0') AS statHour,
  airline_code AS airlineCode,
  success_count AS successCount
FROM airline_booking_agg
WHERE stat_date = '2026-05-29'
ORDER BY stat_hour, success_count DESC;
