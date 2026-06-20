package com.college.experiment.storage;

/**
 * 单条聚合结果记录。
 *
 * 输入来自步骤2的聚合输出，字段约定为：
 * statDate, statHour, airlineCode, successCount
 */
public final class ResultRecord {

    private final String statDate;
    private final String statHour;
    private final String airlineCode;
    private final long successCount;

    public ResultRecord(String statDate, String statHour, String airlineCode, long successCount) {
        if (statDate == null || statDate.trim().length() == 0) {
            throw new IllegalArgumentException("statDate must not be empty");
        }
        if (statHour == null || statHour.trim().length() == 0) {
            throw new IllegalArgumentException("statHour must not be empty");
        }
        if (airlineCode == null || airlineCode.trim().length() == 0) {
            throw new IllegalArgumentException("airlineCode must not be empty");
        }
        if (successCount < 0L) {
            throw new IllegalArgumentException("successCount must not be negative");
        }
        this.statDate = statDate.trim();
        this.statHour = statHour.trim();
        this.airlineCode = airlineCode.trim();
        this.successCount = successCount;
    }

    public String getStatDate() {
        return statDate;
    }

    public String getStatHour() {
        return statHour;
    }

    public String getAirlineCode() {
        return airlineCode;
    }

    public long getSuccessCount() {
        return successCount;
    }

    /**
     * Hive 分区目录只负责存放非分区字段，所以这里只输出：
     * airlineCode\tsuccessCount
     */
    public String toHiveDataLine() {
        return airlineCode + "\t" + successCount;
    }
}