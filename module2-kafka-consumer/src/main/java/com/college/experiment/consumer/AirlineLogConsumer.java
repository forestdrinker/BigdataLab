package com.college.experiment.consumer;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileWriter;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class AirlineLogConsumer {

    private static final Pattern AIRLINE_SUCCESS_PATTERN = Pattern.compile("([A-Z0-9]+):success;");
    private static final String OUTPUT_HEADER = "statDate,statHour,airlineCode,successCount";

    public static void main(String[] args) throws Exception {
        Properties app = loadDefaultAppProperties();
        parseArgs(args, app);

        String bootstrapServers = required(app, "bootstrap.servers");
        String topic = required(app, "topic");
        String groupId = required(app, "group.id");
        String outputFile = required(app, "output.file");
        int pollTimeoutMs = parseInt(app.getProperty("poll.timeout.ms", "1000"), "poll.timeout.ms");
        long maxMessages = parseLong(app.getProperty("max.messages", "0"), "max.messages");
        long idleTimeoutMs = parseLong(app.getProperty("idle.timeout.ms", "30000"), "idle.timeout.ms");
        boolean enableConsoleOutput = Boolean.parseBoolean(app.getProperty("console.output", "true"));

        System.out.println("========== Module 2 Kafka Consumer ==========");
        System.out.println("bootstrap.servers  = " + bootstrapServers);
        System.out.println("topic              = " + topic);
        System.out.println("group.id           = " + groupId);
        System.out.println("output.file        = " + outputFile);
        System.out.println("poll.timeout.ms    = " + pollTimeoutMs);
        System.out.println("max.messages       = " + (maxMessages == 0 ? "unlimited" : maxMessages));
        System.out.println("idle.timeout.ms    = " + idleTimeoutMs);
        System.out.println("console.output     = " + enableConsoleOutput);

        Map<String, AtomicLong> aggregation = new LinkedHashMap<String, AtomicLong>();
        AtomicLong totalReceived = new AtomicLong(0);
        AtomicLong totalProcessed = new AtomicLong(0);
        AtomicLong totalSkipped = new AtomicLong(0);
        long lastMessageTime = System.currentTimeMillis();

        KafkaConsumer<String, String> consumer = null;
        try {
            consumer = new KafkaConsumer<String, String>(buildKafkaProperties(app));
            consumer.subscribe(Collections.singletonList(topic));

            System.out.println("========== Start Consuming ==========");

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(pollTimeoutMs);
                
                if (records.count() == 0) {
                    if (maxMessages > 0 && totalReceived.get() >= maxMessages) {
                        break;
                    }
                    if (System.currentTimeMillis() - lastMessageTime > idleTimeoutMs) {
                        System.out.println("No messages received for " + idleTimeoutMs + "ms, exiting...");
                        break;
                    }
                    continue;
                }

                lastMessageTime = System.currentTimeMillis();

                for (ConsumerRecord<String, String> record : records) {
                    totalReceived.incrementAndGet();
                    
                    if (maxMessages > 0 && totalReceived.get() > maxMessages) {
                        break;
                    }

                    String value = record.value();
                    if (value == null || value.trim().isEmpty()) {
                        totalSkipped.incrementAndGet();
                        continue;
                    }

                    processLogLine(value, aggregation);
                    totalProcessed.incrementAndGet();

                    if (enableConsoleOutput && totalProcessed.get() % 100 == 0) {
                        System.out.println("Processed: " + totalProcessed.get() + " | Received: " + totalReceived.get());
                    }
                }

                if (maxMessages > 0 && totalReceived.get() >= maxMessages) {
                    break;
                }
            }

        } finally {
            if (consumer != null) {
                consumer.close();
            }
        }

        writeOutput(aggregation, outputFile);
        
        System.out.println("========== Consumer Finished ==========");
        System.out.println("received messages  = " + totalReceived.get());
        System.out.println("processed messages = " + totalProcessed.get());
        System.out.println("skipped messages   = " + totalSkipped.get());
        System.out.println("aggregated groups  = " + aggregation.size());
        System.out.println("output file        = " + new File(outputFile).getAbsolutePath());
    }

    private static void processLogLine(String line, Map<String, AtomicLong> aggregation) {
        String[] parts = line.split(",");
        if (parts.length < 2) {
            return;
        }

        String logType = parts[1].trim();
        if (!"ITARES".equals(logType)) {
            return;
        }

        String dateStr = parts[2].trim();
        String hourStr = parts[3].trim();
        
        String formattedDate = formatDate(dateStr);
        
        String lastField = parts[parts.length - 1];
        Matcher matcher = AIRLINE_SUCCESS_PATTERN.matcher(lastField);
        
        while (matcher.find()) {
            String airlineCode = matcher.group(1);
            String key = formattedDate + "," + hourStr + "," + airlineCode;
            AtomicLong counter = aggregation.get(key);
            if (counter == null) {
                counter = new AtomicLong(0);
                aggregation.put(key, counter);
            }
            counter.incrementAndGet();
        }
    }

    private static String formatDate(String dateStr) {
        if (dateStr.length() == 8) {
            return dateStr.substring(0, 4) + "-" + dateStr.substring(4, 6) + "-" + dateStr.substring(6, 8);
        }
        return dateStr;
    }

    private static void writeOutput(Map<String, AtomicLong> aggregation, String outputFile) throws Exception {
        File file = new File(outputFile);
        File parentDir = file.getParentFile();
        if (parentDir != null && !parentDir.exists()) {
            parentDir.mkdirs();
        }

        BufferedWriter writer = new BufferedWriter(new FileWriter(file));
        try {
            writer.write(OUTPUT_HEADER);
            writer.newLine();

            List<String> sortedKeys = new ArrayList<String>(aggregation.keySet());
            Collections.sort(sortedKeys);

            for (String key : sortedKeys) {
                long count = aggregation.get(key).get();
                writer.write(key + "," + count);
                writer.newLine();
            }
        } finally {
            writer.close();
        }
        System.out.println("Aggregation result written to: " + file.getAbsolutePath());
    }

    private static Properties buildKafkaProperties(Properties app) {
        Properties props = new Properties();
        props.put("bootstrap.servers", app.getProperty("bootstrap.servers"));
        props.put("group.id", app.getProperty("group.id"));
        props.put("enable.auto.commit", app.getProperty("enable.auto.commit", "true"));
        props.put("auto.commit.interval.ms", app.getProperty("auto.commit.interval.ms", "1000"));
        props.put("session.timeout.ms", app.getProperty("session.timeout.ms", "30000"));
        props.put("auto.offset.reset", app.getProperty("auto.offset.reset", "earliest"));
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        return props;
    }

    private static Properties loadDefaultAppProperties() {
        Properties p = new Properties();
        p.setProperty("bootstrap.servers", "localhost:9092");
        p.setProperty("topic", "airline_log_topic");
        p.setProperty("group.id", "airline-log-consumer-group");
        p.setProperty("output.file", "output/aggregation_result.csv");
        p.setProperty("poll.timeout.ms", "1000");
        p.setProperty("max.messages", "0");
        p.setProperty("idle.timeout.ms", "30000");
        p.setProperty("console.output", "true");
        p.setProperty("enable.auto.commit", "true");
        p.setProperty("auto.commit.interval.ms", "1000");
        p.setProperty("session.timeout.ms", "30000");
        p.setProperty("auto.offset.reset", "earliest");
        return p;
    }

    private static void parseArgs(String[] args, Properties app) throws Exception {
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if ("--help".equals(arg) || "-h".equals(arg)) {
                printUsageAndExit();
            } else if ("--config".equals(arg)) {
                String configPath = nextArg(args, ++i, "--config");
                FileInputStream in = new FileInputStream(configPath);
                try {
                    app.load(in);
                } finally {
                    in.close();
                }
            } else if (arg.startsWith("--")) {
                String key = arg.substring(2);
                String value = nextArg(args, ++i, arg);
                app.setProperty(key, value);
            } else {
                throw new IllegalArgumentException("Unknown argument: " + arg + ". Use --help for usage.");
            }
        }
    }

    private static String nextArg(String[] args, int index, String name) {
        if (index >= args.length) {
            throw new IllegalArgumentException("Missing value for " + name);
        }
        return args[index];
    }

    private static String required(Properties props, String key) {
        String value = props.getProperty(key);
        if (value == null || value.trim().length() == 0) {
            throw new IllegalArgumentException("Missing required property: " + key);
        }
        return value.trim();
    }

    private static long parseLong(String value, String fieldName) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(fieldName + " must be a number: " + value, e);
        }
    }

    private static int parseInt(String value, String fieldName) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(fieldName + " must be a number: " + value, e);
        }
    }

    private static void printUsageAndExit() {
        System.out.println("Usage:");
        System.out.println("  java com.college.experiment.consumer.AirlineLogConsumer \\");
        System.out.println("    --config config/consumer.properties");
        System.out.println();
        System.out.println("Common overrides:");
        System.out.println("  --bootstrap.servers localhost:9092 --topic airline_log_topic \\");
        System.out.println("  --group.id airline-log-consumer-group --output.file output/result.csv");
        System.exit(0);
    }
}
