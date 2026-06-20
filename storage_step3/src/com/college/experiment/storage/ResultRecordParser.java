package com.college.experiment.storage;

/**
 * 步骤2结果文件解析器。
 *
 * 支持两种输入格式：
 * 1. 逗号分隔：2026-05-29,13,CA,102
 * 2. 制表符分隔：2026-05-29\t13\tCA\t102
 */
public final class ResultRecordParser {

    private ResultRecordParser() {
    }

    public static ResultRecord parse(String line) {
        if (line == null) {
            return null;
        }

        String trimmed = line.trim();
        if (trimmed.length() == 0) {
            return null;
        }

        if (trimmed.startsWith("#")) {
            return null;
        }

        String lower = trimmed.toLowerCase();
        if (lower.startsWith("statdate") || lower.startsWith("date") || lower.startsWith("统计日期")) {
            return null;
        }

        String[] parts;
        if (trimmed.indexOf('\t') >= 0) {
            parts = trimmed.split("\t");
        } else {
            parts = trimmed.split(",");
        }

        if (parts.length < 4) {
            throw new IllegalArgumentException("Invalid result line, expected at least 4 columns: " + line);
        }

        String statDate = parts[0].trim();
        String statHour = parts[1].trim();
        String airlineCode = parts[2].trim();
        long successCount;

        try {
            successCount = Long.parseLong(parts[3].trim());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("Invalid successCount in line: " + line, ex);
        }

        return new ResultRecord(statDate, statHour, airlineCode, successCount);
    }
}