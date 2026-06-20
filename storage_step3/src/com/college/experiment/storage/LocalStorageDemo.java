package com.college.experiment.storage;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 本地演示/测试模式：在没有 Hadoop/HDFS 集群的情况下，
 * 在本地文件系统模拟 HDFS 的分区目录结构和数据写入。
 *
 * 输出目录结构（本地，与 HDFS 完全对应）：
 * ./output_local/
 *   _storage_manifest.txt
 *   dt=2018-08-30/
 *     hour=00/
 *       part-00000.tsv
 *     hour=01/
 *       part-00000.tsv
 *   ...
 *
 * 用途：
 *   1. 在 Windows 开发机上验证存储逻辑的正确性
 *   2. 检查分区结果和数据格式
 *   3. 作为实验报告的截图素材
 *
 * 兼容：纯 JDK 7+，不依赖任何 Hadoop/HBase 组件
 */
public final class LocalStorageDemo {

    private static final String SEP = "";

    private LocalStorageDemo() {
    }

    /**
     * @param args [0] 输入文件路径 (步骤2聚合结果)
     *             [1] 可选，本地输出目录 (默认 ./output_local)
     */
    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            printUsage();
            System.exit(1);
        }

        String inputPath = args[0];
        String outputDir = args.length >= 2 ? args[1] : "./output_local";

        System.out.println("========== Module 3: Local Storage Demo (No Hadoop Required) ==========");
        System.out.println("Input file  : " + inputPath);
        System.out.println("Output dir  : " + outputDir);
        System.out.println();

        // 1. 加载数据
        List<ResultRecord> records = loadRecords(inputPath);
        if (records.isEmpty()) {
            System.out.println("[WARN] No valid records found in input file: " + inputPath);
            return;
        }
        System.out.println("[INFO] Loaded " + records.size() + " records from input file");
        printDataSummary(records);

        // 2. 分区
        Map<String, List<ResultRecord>> partitions = groupByDateAndHour(records);
        System.out.println("[INFO] Grouped into " + partitions.size() + " partitions");
        System.out.println();

        // 3. 创建输出目录
        File outDir = new File(outputDir);
        cleanOutputDir(outDir);
        if (!outDir.exists() && !outDir.mkdirs()) {
            throw new IOException("Failed to create output directory: " + outDir.getAbsolutePath());
        }

        // 4. 写 manifest
        File manifestFile = new File(outDir, "_storage_manifest.txt");
        writeManifest(manifestFile, inputPath, partitions, records.size());
        System.out.println("[INFO] Created manifest: " + manifestFile.getAbsolutePath());

        // 5. 写各分区
        int partIdx = 0;
        for (Map.Entry<String, List<ResultRecord>> entry : partitions.entrySet()) {
            String partitionKey = entry.getKey();
            List<ResultRecord> partitionRecords = entry.getValue();

            String[] keyParts = partitionKey.split(SEP);
            String statDate = keyParts[0];
            String statHour = keyParts[1];

            String partDirPath = outputDir + File.separator + "dt=" + statDate + File.separator + "hour=" + statHour;
            File partDir = new File(partDirPath);
            if (!partDir.exists() && !partDir.mkdirs()) {
                throw new IOException("Failed to create partition dir: " + partDirPath);
            }

            File partFile = new File(partDir, "part-00000.tsv");
            writePartitionFile(partFile, partitionRecords);
            partIdx++;

            System.out.println("[INFO] [" + partIdx + "/" + partitions.size() + "] "
                    + "dt=" + statDate + ", hour=" + statHour
                    + ", rows=" + partitionRecords.size()
                    + " -> " + partDirPath);
        }

        // 6. 生成摘要
        System.out.println();
        System.out.println("========== Local Demo Finished ==========");
        System.out.println("Output directory : " + outDir.getAbsolutePath());
        System.out.println("Total rows       : " + records.size());
        System.out.println("Partition count  : " + partitions.size());
        System.out.println();
        System.out.println("验证：可以在资源管理器中打开输出目录查看分区结构");
        System.out.println("目录结构可用于实验报告截图");
    }

    // ==================== 工具方法 ====================

    private static void printDataSummary(List<ResultRecord> records) {
        long totalSuccess = 0;
        String minDate = null, maxDate = null;
        String firstHour = null, lastHour = null;
        int airlineCount = 0;
        String prevAirline = null;

        List<String> sortedAirlines = new ArrayList<String>();
        for (ResultRecord r : records) {
            totalSuccess += r.getSuccessCount();
            if (minDate == null || r.getStatDate().compareTo(minDate) < 0) minDate = r.getStatDate();
            if (maxDate == null || r.getStatDate().compareTo(maxDate) > 0) maxDate = r.getStatDate();
            if (firstHour == null) firstHour = r.getStatHour();
            lastHour = r.getStatHour();
            sortedAirlines.add(r.getAirlineCode());
        }
        Collections.sort(sortedAirlines);
        for (String c : sortedAirlines) {
            if (!c.equals(prevAirline)) {
                airlineCount++;
                prevAirline = c;
            }
        }

        System.out.println("[SUMMARY] Date range  : " + minDate + " ~ " + maxDate);
        System.out.println("[SUMMARY] Hour range  : " + firstHour + " ~ " + lastHour);
        System.out.println("[SUMMARY] Airlines    : " + airlineCount);
        System.out.println("[SUMMARY] Total success: " + totalSuccess);
    }

    /**
     * 加载并解析输入文件（不依赖 Hadoop）。
     */
    private static List<ResultRecord> loadRecords(String inputPath) throws IOException {
        File file = new File(inputPath);
        if (!file.exists()) {
            throw new IOException("Input file does not exist: " + inputPath);
        }

        List<ResultRecord> records = new ArrayList<ResultRecord>();
        BufferedReader reader = null;
        int skipped = 0;
        int lineNo = 0;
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

        // 排序: date+hour+airline
        Collections.sort(records, new Comparator<ResultRecord>() {
            @Override
            public int compare(ResultRecord left, ResultRecord right) {
                int dc = left.getStatDate().compareTo(right.getStatDate());
                if (dc != 0) return dc;
                int hc = left.getStatHour().compareTo(right.getStatHour());
                if (hc != 0) return hc;
                return left.getAirlineCode().compareTo(right.getAirlineCode());
            }
        });
        return records;
    }

    private static Map<String, List<ResultRecord>> groupByDateAndHour(List<ResultRecord> records) {
        Map<String, List<ResultRecord>> partitions = new LinkedHashMap<String, List<ResultRecord>>();
        for (ResultRecord record : records) {
            String key = record.getStatDate() + SEP + record.getStatHour();
            List<ResultRecord> part = partitions.get(key);
            if (part == null) {
                part = new ArrayList<ResultRecord>();
                partitions.put(key, part);
            }
            part.add(record);
        }
        return partitions;
    }

    private static void cleanOutputDir(File dir) {
        if (dir.exists()) {
            deleteRecursive(dir);
        }
    }

    private static void deleteRecursive(File f) {
        if (f.isDirectory()) {
            File[] children = f.listFiles();
            if (children != null) {
                for (File child : children) {
                    deleteRecursive(child);
                }
            }
        }
        f.delete();
    }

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

    private static void writeManifest(File manifest, String inputPath,
                                      Map<String, List<ResultRecord>> partitions,
                                      int totalRows) throws IOException {
        BufferedWriter writer = null;
        try {
            writer = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(manifest), "UTF-8"));
            writer.write("inputFile=" + inputPath);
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

    private static void printUsage() {
        System.out.println("Module 3 - Local Storage Demo (No Hadoop required)");
        System.out.println();
        System.out.println("Usage:");
        System.out.println("  java com.college.experiment.storage.LocalStorageDemo <inputFile> [outputDir]");
        System.out.println();
        System.out.println("Arguments:");
        System.out.println("  inputFile   - 步骤2输出的聚合结果文件 (CSV/TSV)");
        System.out.println("  outputDir   - 本地输出目录 (默认: ./output_local)");
        System.out.println();
        System.out.println("Example:");
        System.out.println("  java com.college.experiment.storage.LocalStorageDemo output/aggregation_result.csv");
    }
}
