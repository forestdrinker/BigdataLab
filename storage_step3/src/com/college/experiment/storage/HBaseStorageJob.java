package com.college.experiment.storage;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;

/**
 * 步骤3扩展：将步骤2的聚合结果写入 HBase（额外加分项）。
 *
 * HBase 表设计：
 *   - 表名      : airline_success_result
 *   - RowKey    : {statDate}_{statHour}_{airlineCode}
 *                 例如 "2018-08-30_00_CA"
 *   - 列族 cf   :
 *       - cf:statDate      (STRING) 统计日期
 *       - cf:statHour      (STRING) 统计小时
 *       - cf:airlineCode   (STRING) 航空公司代码
 *       - cf:successCount  (LONG)   成功预订数量
 *
 * 优点：
 *   1. RowKey 按日期+小时+航司排序，便于按时间段做范围扫描
 *   2. 查询某个日期某小时的某航司数据仅需一次 GET
 *   3. 可以用 HBase shell 直接查询，也可以在报告里展示 HBase 表设计思路
 *
 * 兼容：Java 7+，HBase 1.2.6+，Hadoop 2.6.5+
 */
public final class HBaseStorageJob {

    private static final byte[] CF = Bytes.toBytes("cf");
    private static final byte[] COL_STAT_DATE = Bytes.toBytes("statDate");
    private static final byte[] COL_STAT_HOUR = Bytes.toBytes("statHour");
    private static final byte[] COL_AIRLINE_CODE = Bytes.toBytes("airlineCode");
    private static final byte[] COL_SUCCESS_COUNT = Bytes.toBytes("successCount");

    private static final int BATCH_SIZE = 100; // 每批 Put 数量

    private HBaseStorageJob() {
    }

    /**
     * 主入口。
     * @param args [0] 输入文件路径 (步骤2聚合结果)
     *             [1] HBase 表名，默认 airline_success_result
     *             [2] 可选，ZooKeeper 地址，默认 localhost:2181
     */
    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            printUsage();
            System.exit(1);
        }

        String inputPath = args[0];
        String tableName = args.length >= 2 ? args[1] : "airline_success_result";
        String zkQuorum = args.length >= 3 ? args[2] : "localhost:2181";

        System.out.println("========== Module 3: HBase Result Storage ==========");
        System.out.println("Input file    : " + inputPath);
        System.out.println("Table name    : " + tableName);
        System.out.println("ZK quorum     : " + zkQuorum);
        System.out.println();

        // 第1步：加载记录
        List<ResultRecord> records = loadRecords(inputPath);
        if (records.isEmpty()) {
            System.out.println("[WARN] No valid records found in input file: " + inputPath);
            return;
        }
        System.out.println("[INFO] Loaded " + records.size() + " records");

        // 第2步：配置 HBase 连接
        Configuration conf = HBaseConfiguration.create();
        conf.set("hbase.zookeeper.quorum", zkQuorum.replaceAll(":\\d+$", ""));
        String port = "2181";
        if (zkQuorum.contains(":")) {
            port = zkQuorum.substring(zkQuorum.lastIndexOf(":") + 1);
        }
        conf.set("hbase.zookeeper.property.clientPort", port);

        Connection connection = null;
        Table table = null;
        int totalWritten = 0;

        try {
            connection = ConnectionFactory.createConnection(conf);
            TableName tn = TableName.valueOf(tableName);
            table = connection.getTable(tn);

            System.out.println("[INFO] Connected to HBase, table: " + tableName);
            System.out.println("[INFO] Starting batch write (batchSize=" + BATCH_SIZE + ")...");

            // 第3步：批量写入 HBase
            List<Put> batch = new ArrayList<Put>(BATCH_SIZE);

            for (int i = 0; i < records.size(); i++) {
                ResultRecord record = records.get(i);
                Put put = buildPut(record);
                batch.add(put);

                // 达到批次大小后 flush
                if (batch.size() >= BATCH_SIZE || i == records.size() - 1) {
                    table.put(batch);
                    totalWritten += batch.size();
                    batch.clear();

                    if (totalWritten % 1000 == 0 || totalWritten == records.size()) {
                        System.out.println("[INFO] Written " + totalWritten + "/" + records.size() + " records");
                    }
                }
            }

            System.out.println();
            System.out.println("========== HBase Storage Finished ==========");
            System.out.println("Table name        : " + tableName);
            System.out.println("Total rows written: " + totalWritten);
            System.out.println("Status            : SUCCESS");
            System.out.println();
            System.out.println("验证数据（HBase shell）：");
            System.out.println("  scan 'airline_success_result', {LIMIT => 10}");
            System.out.println("  get 'airline_success_result', '2018-08-30_00_CA'");
            System.out.println("  count 'airline_success_result'");

        } finally {
            if (table != null) {
                try { table.close(); } catch (IOException e) { /* ignore */ }
            }
            if (connection != null) {
                try { connection.close(); } catch (IOException e) { /* ignore */ }
            }
        }
    }

    /**
     * 构建一条 Put。
     * RowKey = statDate_statHour_airlineCode
     */
    private static Put buildPut(ResultRecord record) {
        String rowKey = record.getStatDate() + "_" + record.getStatHour() + "_" + record.getAirlineCode();
        Put put = new Put(Bytes.toBytes(rowKey));

        put.addColumn(CF, COL_STAT_DATE, Bytes.toBytes(record.getStatDate()));
        put.addColumn(CF, COL_STAT_HOUR, Bytes.toBytes(record.getStatHour()));
        put.addColumn(CF, COL_AIRLINE_CODE, Bytes.toBytes(record.getAirlineCode()));
        put.addColumn(CF, COL_SUCCESS_COUNT, Bytes.toBytes(record.getSuccessCount()));

        return put;
    }

    /**
     * 从输入文件加载记录（应用同 HDFS 模块的解析和去重逻辑）。
     */
    private static List<ResultRecord> loadRecords(String inputPath) throws IOException {
        File file = new File(inputPath);
        if (!file.exists()) {
            throw new IOException("Input file does not exist: " + inputPath);
        }

        List<ResultRecord> records = new ArrayList<ResultRecord>();
        BufferedReader reader = null;
        int skipped = 0;
        try {
            reader = new BufferedReader(new InputStreamReader(new FileInputStream(file), "UTF-8"));
            String line;
            while ((line = reader.readLine()) != null) {
                try {
                    ResultRecord record = ResultRecordParser.parse(line);
                    if (record != null) {
                        records.add(record);
                    } else {
                        skipped++;
                    }
                } catch (IllegalArgumentException e) {
                    skipped++;
                }
            }
        } finally {
            if (reader != null) {
                reader.close();
            }
        }
        System.out.println("[INFO] Parsed " + records.size() + " records, skipped " + skipped + " lines");
        return records;
    }

    private static void printUsage() {
        System.out.println("Module 3 - HBase Result Storage (Extra Credit)");
        System.out.println();
        System.out.println("Usage:");
        System.out.println("  java com.college.experiment.storage.HBaseStorageJob <inputFile> [tableName] [zkQuorum]");
        System.out.println();
        System.out.println("Arguments:");
        System.out.println("  inputFile  - 步骤2输出的聚合结果文件");
        System.out.println("  tableName  - HBase 表名 (默认: airline_success_result)");
        System.out.println("  zkQuorum   - ZooKeeper 地址 (默认: localhost:2181)");
        System.out.println();
        System.out.println("Examples:");
        System.out.println("  java com.college.experiment.storage.HBaseStorageJob output/aggregation_result.csv");
        System.out.println("  java com.college.experiment.storage.HBaseStorageJob step2.tsv airline_success_result master:2181");
    }
}
