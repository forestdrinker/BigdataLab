package com.college.experiment.storage;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * 步骤3：把步骤2的聚合结果写入 HDFS（含 Hive 分区兼容目录结构）。
 *
 * 输入文件格式（来自步骤2的聚合输出）：
 * statDate, statHour, airlineCode, successCount
 *
 * HDFS 输出结构（Hive 兼容分区目录）：
 * /baseDir/
 *   _storage_manifest.txt           -- 存储清单（行数、分区数、时间戳）
 *   dt=2018-08-30/
 *     hour=00/
 *       part-00000.tsv              -- 内部两列: airlineCode\tsuccessCount
 *     hour=01/
 *       part-00000.tsv
 *
 * 兼容：Java 7+，Hadoop 2.6+，支持逗号和制表符两种输入分隔符。
 */
public final class ResultStorageJob {

    private static final String SEP = "";

    private ResultStorageJob() {
    }

    /**
     * 主入口。
     * @param args [0] 输入文件路径 (步骤2的 CSV/TSV 聚合结果)
     *             [1] HDFS 目标根目录，如 /experiment/airline_result
     *             [2] 可选，hdfs 命令名，默认 "hdfs"
     */
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            printUsage();
            System.exit(1);
        }

        String inputPath = args[0];
        String hdfsBaseDir = args[1];
        // 去掉尾部斜杠，避免双斜杠
        while (hdfsBaseDir.endsWith("/")) {
            hdfsBaseDir = hdfsBaseDir.substring(0, hdfsBaseDir.length() - 1);
        }
        String hdfsCommand = args.length >= 3 ? args[2] : "hdfs";

        System.out.println("========== Module 3: HDFS Result Storage ==========");
        System.out.println("Input file    : " + inputPath);
        System.out.println("HDFS base dir : " + hdfsBaseDir);
        System.out.println("HDFS command  : " + hdfsCommand);
        System.out.println();

        // 第1步：加载并解析输入文件
        List<ResultRecord> records = loadRecords(inputPath);
        if (records.isEmpty()) {
            System.out.println("[WARN] No valid records found in input file: " + inputPath);
            return;
        }
        System.out.println("[INFO] Loaded " + records.size() + " records from input file");

        // 第2步：按日期+小时分区
        Map<String, List<ResultRecord>> partitions = groupByDateAndHour(records);
        System.out.println("[INFO] Grouped into " + partitions.size() + " partitions");

        // 第3步：创建本地临时目录（上传后会被清理）
        File stagingDir = createStagingDir();
        System.out.println("[INFO] Staging directory: " + stagingDir.getAbsolutePath());

        try {
            // 第4步：生成 manifest
            File manifest = new File(stagingDir, "_storage_manifest.txt");
            writeManifest(manifest, inputPath, partitions, records.size());

            // 第5步：连接HDFS，上传 manifest
            HdfsCli cli = new HdfsCli(hdfsCommand);

            // 先确保目标根目录存在（若已有旧数据则提示）
            try {
                if (cli.exists(hdfsBaseDir)) {
                    System.out.println("[WARN] Target HDFS dir already exists, files may be overwritten: " + hdfsBaseDir);
                }
            } catch (IOException e) {
                // exists() 查询失败不致命，可能是路径不存在
            }

            cli.mkdirs(hdfsBaseDir);
            cli.putFile(manifest.getAbsolutePath(), hdfsBaseDir + "/_storage_manifest.txt");
            System.out.println("[INFO] Uploaded manifest to " + hdfsBaseDir + "/_storage_manifest.txt");

            // 第6步：逐分区写入
            int uploadedPartitions = 0;
            for (Map.Entry<String, List<ResultRecord>> entry : partitions.entrySet()) {
                String partitionKey = entry.getKey();
                List<ResultRecord> partitionRecords = entry.getValue();

                String[] keyParts = partitionKey.split(SEP);
                String statDate = keyParts[0];
                String statHour = keyParts[1];

                // 写本地临时文件
                File partitionFile = new File(stagingDir, buildPartitionFileName(statDate, statHour));
                writePartitionFile(partitionFile, partitionRecords);

                // 上传到 HDFS
                String partitionDir = hdfsBaseDir + "/dt=" + statDate + "/hour=" + statHour;
                cli.mkdirs(partitionDir);
                cli.putFile(partitionFile.getAbsolutePath(), partitionDir + "/part-00000.tsv");

                uploadedPartitions++;
                System.out.println("[INFO] [" + uploadedPartitions + "/" + partitions.size()
                        + "] dt=" + statDate + ", hour=" + statHour
                        + ", rows=" + partitionRecords.size());
            }

            System.out.println();
            System.out.println("========== Storage Finished ==========");
            System.out.println("HDFS base dir     : " + hdfsBaseDir);
            System.out.println("Total rows        : " + records.size());
            System.out.println("Partition count   : " + partitions.size());
            System.out.println("Status            : SUCCESS");
            System.out.println();
            System.out.println("Hive 建表后执行以下命令加载分区：");
            System.out.println("  MSCK REPAIR TABLE airline_success_result;");
            System.out.println();
            System.out.println("或手动添加分区：");
            System.out.println("  ALTER TABLE airline_success_result ADD PARTITION (dt='"
                    + records.get(0).getStatDate() + "', hour='XX');");

        } finally {
            // 第7步：清理本地临时文件
            cleanupStagingDir(stagingDir);
        }
    }

    // ==================== 工具方法 ====================

    private static void printUsage() {
        System.out.println("Module 3 - HDFS Result Storage");
        System.out.println();
        System.out.println("Usage:");
        System.out.println("  java com.college.experiment.storage.ResultStorageJob <inputFile> <hdfsBaseDir> [hdfsCommand]");
        System.out.println();
        System.out.println("Arguments:");
        System.out.println("  inputFile    - 步骤2输出的聚合结果文件 (CSV/TSV)");
        System.out.println("  hdfsBaseDir  - HDFS 上的目标根目录，如 /experiment/airline_result");
        System.out.println("  hdfsCommand  - 可选，hdfs 命令路径，默认 hdfs");
        System.out.println();
        System.out.println("Examples:");
        System.out.println("  java com.college.experiment.storage.ResultStorageJob output/aggregation_result.csv /experiment/airline_result");
        System.out.println("  java com.college.experiment.storage.ResultStorageJob step2.tsv /data/airline hdfs");
    }

    /**
     * 从输入文件加载所有有效记录，按 date+hour+airline 排序并去重。
     */
    private static List<ResultRecord> loadRecords(String inputPath) throws IOException {
        File file = new File(inputPath);
        if (!file.exists()) {
            throw new IOException("Input file does not exist: " + inputPath);
        }
        if (!file.isFile()) {
            throw new IOException("Input path is not a file: " + inputPath);
        }

        List<ResultRecord> records = new ArrayList<ResultRecord>();
        BufferedReader reader = null;
        int lineNo = 0;
        int skipped = 0;
        try {
            reader = new BufferedReader(new InputStreamReader(new FileInputStream(file), "UTF-8"));
            String line;
            while ((line = reader.readLine()) != null) {
                lineNo++;
                try {
                    ResultRecord record = ResultRecordParser.parse(line);
                    if (record != null) {
                        records.add(record);
                    } else {
                        skipped++;
                    }
                } catch (IllegalArgumentException e) {
                    System.err.println("[WARN] Line " + lineNo + " skipped: " + e.getMessage());
                    skipped++;
                }
            }
        } finally {
            if (reader != null) {
                reader.close();
            }
        }

        System.out.println("[INFO] Read " + lineNo + " lines, parsed " + records.size()
                + " records, skipped " + skipped + " lines");

        // 排序：date, hour, airline, count DESC
        Collections.sort(records, new Comparator<ResultRecord>() {
            @Override
            public int compare(ResultRecord left, ResultRecord right) {
                int dateCompare = left.getStatDate().compareTo(right.getStatDate());
                if (dateCompare != 0) {
                    return dateCompare;
                }
                int hourCompare = left.getStatHour().compareTo(right.getStatHour());
                if (hourCompare != 0) {
                    return hourCompare;
                }
                int airlineCompare = left.getAirlineCode().compareTo(right.getAirlineCode());
                if (airlineCompare != 0) {
                    return airlineCompare;
                }
                // count 降序，最大的排前面
                return Long.compare(right.getSuccessCount(), left.getSuccessCount());
            }
        });

        // 去重：相同 key（date+hour+airline）只保留第一条（count 最大的）
        List<ResultRecord> deduped = new ArrayList<ResultRecord>();
        String prevKey = null;
        for (ResultRecord record : records) {
            String key = record.getStatDate() + SEP + record.getStatHour() + SEP + record.getAirlineCode();
            if (!key.equals(prevKey)) {
                deduped.add(record);
                prevKey = key;
            }
        }

        if (deduped.size() < records.size()) {
            System.out.println("[INFO] Dedup removed " + (records.size() - deduped.size()) + " duplicate records");
        }

        // 重新按 date+hour+airline 排序
        Collections.sort(deduped, new Comparator<ResultRecord>() {
            @Override
            public int compare(ResultRecord left, ResultRecord right) {
                int dateCompare = left.getStatDate().compareTo(right.getStatDate());
                if (dateCompare != 0) {
                    return dateCompare;
                }
                int hourCompare = left.getStatHour().compareTo(right.getStatHour());
                if (hourCompare != 0) {
                    return hourCompare;
                }
                return left.getAirlineCode().compareTo(right.getAirlineCode());
            }
        });

        return deduped;
    }

    /**
     * 按日期+小时分组。
     */
    private static Map<String, List<ResultRecord>> groupByDateAndHour(List<ResultRecord> records) {
        Map<String, List<ResultRecord>> partitions = new LinkedHashMap<String, List<ResultRecord>>();
        for (ResultRecord record : records) {
            String key = record.getStatDate() + SEP + record.getStatHour();
            List<ResultRecord> partitionRecords = partitions.get(key);
            if (partitionRecords == null) {
                partitionRecords = new ArrayList<ResultRecord>();
                partitions.put(key, partitionRecords);
            }
            partitionRecords.add(record);
        }
        return partitions;
    }

    /**
     * 创建本地临时目录，用于在上传 HDFS 前暂存分区文件。
     */
    private static File createStagingDir() throws IOException {
        String tmpBase = System.getProperty("java.io.tmpdir");
        if (tmpBase == null || tmpBase.length() == 0) {
            tmpBase = System.getProperty("user.dir") + File.separator + "tmp";
        }
        String timestamp = new SimpleDateFormat("yyyyMMdd_HHmmss", Locale.CHINA).format(new Date());
        File stagingDir = new File(tmpBase, "storage_step3_" + timestamp);
        if (!stagingDir.exists() && !stagingDir.mkdirs()) {
            throw new IOException("Failed to create staging directory: " + stagingDir.getAbsolutePath());
        }
        return stagingDir;
    }

    /**
     * 清理本地暂存目录及其所有内容。
     */
    private static void cleanupStagingDir(File dir) {
        if (dir != null && dir.exists()) {
            File[] files = dir.listFiles();
            if (files != null) {
                for (File f : files) {
                    if (!f.delete()) {
                        f.deleteOnExit();
                    }
                }
            }
            if (!dir.delete()) {
                dir.deleteOnExit();
            }
            System.out.println("[INFO] Cleaned up staging directory: " + dir.getAbsolutePath());
        }
    }

    private static String buildPartitionFileName(String statDate, String statHour) {
        return "result_" + statDate.replace('-', '_') + "_h" + statHour + ".tsv";
    }

    /**
     * 写分区文件：每行 airlineCode\tsuccessCount。
     */
    private static void writePartitionFile(File file, List<ResultRecord> records) throws IOException {
        BufferedWriter writer = null;
        try {
            writer = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(file), "UTF-8"));
            for (ResultRecord record : records) {
                writer.write(record.toHiveDataLine());
                writer.newLine();
            }
        } finally {
            if (writer != null) {
                writer.close();
            }
        }
    }

    /**
     * 写存储清单文件。
     */
    private static void writeManifest(File manifest,
                                      String inputPath,
                                      Map<String, List<ResultRecord>> partitions,
                                      int totalRows) throws IOException {
        BufferedWriter writer = null;
        try {
            writer = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(manifest), "UTF-8"));
            writer.write("inputFile=" + inputPath);
            writer.newLine();
            writer.write("generatedAt=" + new SimpleDateFormat("yyyy-MM-dd HH:mm:ss", Locale.CHINA).format(new Date()));
            writer.newLine();
            writer.write("totalRows=" + totalRows);
            writer.newLine();
            writer.write("partitionCount=" + partitions.size());
            writer.newLine();
            writer.write("--- partitions ---");
            writer.newLine();
            for (Map.Entry<String, List<ResultRecord>> entry : partitions.entrySet()) {
                String[] keyParts = entry.getKey().split(SEP);
                writer.write("dt=" + keyParts[0] + ",hour=" + keyParts[1] + ",rows=" + entry.getValue().size());
                writer.newLine();
            }
        } finally {
            if (writer != null) {
                writer.close();
            }
        }
    }
}
