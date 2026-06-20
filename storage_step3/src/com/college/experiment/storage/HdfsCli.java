package com.college.experiment.storage;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * HDFS 命令行工具封装，通过调用 hdfs dfs 命令完成文件系统操作。
 *
 * 只依赖 JDK + 集群已安装的 hdfs 命令，无需引入 Hadoop 客户端 jar。
 * 兼容 Java 7 和 Windows/Linux 双平台。
 */
public final class HdfsCli {

    private final String hdfsCommand;

    /**
     * @param hdfsCommand HDFS 命令行工具名，如 "hdfs" 或 "/usr/local/hadoop/bin/hdfs"；
     *                    为 null 或空时默认使用 "hdfs"
     */
    public HdfsCli(String hdfsCommand) {
        if (hdfsCommand == null || hdfsCommand.trim().length() == 0) {
            this.hdfsCommand = "hdfs";
        } else {
            this.hdfsCommand = hdfsCommand.trim();
        }
    }

    /** 递归创建目录（等价于 hdfs dfs -mkdir -p） */
    public void mkdirs(String hdfsDir) throws IOException, InterruptedException {
        runCommand(Arrays.asList(hdfsCommand, "dfs", "-mkdir", "-p", hdfsDir));
    }

    /** 上传本地文件到 HDFS，覆盖已存在的文件 */
    public void putFile(String localFilePath, String hdfsFilePath) throws IOException, InterruptedException {
        runCommand(Arrays.asList(hdfsCommand, "dfs", "-put", "-f", localFilePath, hdfsFilePath));
    }

    /** 删除 HDFS 文件或目录（递归），忽略文件不存在的错误 */
    public void deleteIfExists(String hdfsPath) throws IOException, InterruptedException {
        runCommand(Arrays.asList(hdfsCommand, "dfs", "-rm", "-r", "-f", hdfsPath));
    }

    /**
     * 检查 HDFS 路径是否存在。
     * @return true 如果路径存在（目录或文件）
     */
    public boolean exists(String hdfsPath) throws IOException, InterruptedException {
        try {
            runCommand(Arrays.asList(hdfsCommand, "dfs", "-test", "-e", hdfsPath));
            return true;
        } catch (IOException e) {
            if (e.getMessage() != null && e.getMessage().contains("exit 1")) {
                return false;
            }
            throw e;
        }
    }

    /**
     * 列出 HDFS 目录下的文件和子目录。
     * @return 每行一个条目的输出文本
     */
    public String listDir(String hdfsDir) throws IOException, InterruptedException {
        List<String> cmd = Arrays.asList(hdfsCommand, "dfs", "-ls", hdfsDir);
        ProcessBuilder builder = new ProcessBuilder(new ArrayList<String>(cmd));
        builder.redirectErrorStream(true);
        Process process = builder.start();
        StringBuilder output = new StringBuilder();
        BufferedReader reader = null;
        try {
            reader = new BufferedReader(new InputStreamReader(process.getInputStream(), "UTF-8"));
            String line;
            while ((line = reader.readLine()) != null) {
                output.append(line).append('\n');
            }
        } finally {
            if (reader != null) {
                reader.close();
            }
        }
        int exitCode = process.waitFor();
        if (exitCode != 0) {
            // -ls on non-existent path returns exit 1; don't throw, return empty
            return "";
        }
        return output.toString();
    }

    /**
     * 将本地文本内容直接写入 HDFS 文件（通过管道）。
     * 适用于小文件（如 manifest）。
     */
    public void writeText(String hdfsPath, String content) throws IOException, InterruptedException {
        ProcessBuilder builder = new ProcessBuilder(
                Arrays.asList(hdfsCommand, "dfs", "-put", "-f", "-", hdfsPath));
        builder.redirectErrorStream(true);
        Process process = builder.start();

        // 写入内容并关闭 stdin
        java.io.OutputStream os = null;
        try {
            os = process.getOutputStream();
            os.write(content.getBytes("UTF-8"));
            os.flush();
        } finally {
            if (os != null) {
                os.close();
            }
        }

        // 读取输出
        StringBuilder output = new StringBuilder();
        BufferedReader reader = null;
        try {
            reader = new BufferedReader(new InputStreamReader(process.getInputStream(), "UTF-8"));
            String line;
            while ((line = reader.readLine()) != null) {
                output.append(line).append('\n');
            }
        } finally {
            if (reader != null) {
                reader.close();
            }
        }

        int exitCode = process.waitFor();
        if (exitCode != 0) {
            throw new IOException("HDFS writeText failed (exit " + exitCode
                    + "): " + hdfsPath + "\n" + output.toString());
        }
    }

    /**
     * 底层命令执行方法。返回 exit code 0 表示成功。
     * @throws IOException 命令返回非 0 退出码时抛出
     */
    public int runCommand(List<String> command) throws IOException, InterruptedException {
        ProcessBuilder builder = new ProcessBuilder(new ArrayList<String>(command));
        builder.redirectErrorStream(true);

        Process process = builder.start();
        StringBuilder output = new StringBuilder();
        BufferedReader reader = null;
        try {
            reader = new BufferedReader(new InputStreamReader(process.getInputStream(), "UTF-8"));
            String line;
            while ((line = reader.readLine()) != null) {
                output.append(line).append('\n');
            }
        } finally {
            if (reader != null) {
                reader.close();
            }
        }

        int exitCode = process.waitFor();
        if (exitCode != 0) {
            throw new IOException("HDFS command failed (exit " + exitCode + "): "
                    + command + "\n" + output.toString());
        }
        return exitCode;
    }
}