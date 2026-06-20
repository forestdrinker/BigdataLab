package com.college.experiment.producer;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStreamReader;
import java.util.Properties;
import java.util.concurrent.Future;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Module 1: Kafka producer for the airline GDS log experiment.
 *
 * It reads raw log lines from a text file and sends them to the configured Kafka topic.
 * The message value is kept exactly as the original line so that Module 2 can parse
 * ITARES/ITAREQ records and aggregate success bookings by date/hour/airline.
 *
 * Compatible style: Java 7 syntax, kafka-clients 0.10.x+ API.
 */
public class AirlineLogProducer {

    public static void main(String[] args) throws Exception {
        Properties app = loadDefaultAppProperties();
        parseArgs(args, app);

        String bootstrapServers = required(app, "bootstrap.servers");
        String topic = required(app, "topic");
        String inputFile = required(app, "input.file");
        String encoding = app.getProperty("input.encoding", "UTF-8");
        long intervalMs = parseLong(app.getProperty("send.interval.ms", "200"), "send.interval.ms");
        int loopCount = parseInt(app.getProperty("loop.count", "1"), "loop.count");
        boolean dryRun = Boolean.parseBoolean(app.getProperty("dry.run", "false"));

        File file = new File(inputFile);
        if (!file.exists() || !file.isFile()) {
            throw new IllegalArgumentException("input.file does not exist: " + inputFile);
        }
        if (loopCount < 1) {
            throw new IllegalArgumentException("loop.count must be >= 1");
        }

        System.out.println("========== Module 1 Kafka Producer ==========");
        System.out.println("bootstrap.servers = " + bootstrapServers);
        System.out.println("topic             = " + topic);
        System.out.println("input.file        = " + file.getAbsolutePath());
        System.out.println("send.interval.ms  = " + intervalMs);
        System.out.println("loop.count        = " + loopCount);
        System.out.println("dry.run           = " + dryRun);

        KafkaProducer<String, String> producer = null;
        try {
            if (!dryRun) {
                producer = new KafkaProducer<String, String>(buildKafkaProperties(app));
            }

            long totalSent = 0L;
            long totalSkipped = 0L;
            for (int round = 1; round <= loopCount; round++) {
                SendResult result = sendFileOnce(producer, topic, file, encoding, intervalMs, dryRun, round);
                totalSent += result.sent;
                totalSkipped += result.skipped;
            }

            if (producer != null) {
                producer.flush();
            }
            System.out.println("========== Producer Finished ==========");
            System.out.println("sent messages    = " + totalSent);
            System.out.println("skipped lines     = " + totalSkipped);
            System.out.println("target topic      = " + topic);
        } finally {
            if (producer != null) {
                producer.close();
            }
        }
    }

    private static SendResult sendFileOnce(KafkaProducer<String, String> producer, String topic, File file,
                                           String encoding, long intervalMs, boolean dryRun, int round)
            throws Exception {
        BufferedReader reader = new BufferedReader(new InputStreamReader(new FileInputStream(file), encoding));
        long sent = 0L;
        long skipped = 0L;
        int lineNo = 0;
        try {
            String line;
            while ((line = reader.readLine()) != null) {
                lineNo++;
                line = trimBom(line).trim();
                if (line.length() == 0) {
                    skipped++;
                    continue;
                }

                String key = buildMessageKey(line, lineNo, round);
                if (dryRun) {
                    System.out.println("[DRY_RUN] key=" + key + ", value=" + line);
                } else {
                    ProducerRecord<String, String> record = new ProducerRecord<String, String>(topic, key, line);
                    Future<RecordMetadata> future = producer.send(record);
                    // Wait for broker acknowledgement to make classroom debugging deterministic.
                    RecordMetadata metadata = future.get();
                    System.out.println("sent line=" + lineNo + ", key=" + key
                            + ", partition=" + metadata.partition() + ", offset=" + metadata.offset());
                }
                sent++;

                if (intervalMs > 0) {
                    Thread.sleep(intervalMs);
                }
            }
        } finally {
            reader.close();
        }
        System.out.println("round " + round + " finished, sent=" + sent + ", skipped=" + skipped);
        return new SendResult(sent, skipped);
    }

    private static String buildMessageKey(String line, int lineNo, int round) {
        String[] parts = line.split(",", 5);
        if (parts.length >= 4) {
            return parts[0] + "_" + parts[1] + "_" + parts[2] + "_" + parts[3] + "_r" + round + "_l" + lineNo;
        }
        return "round" + round + "_line" + lineNo;
    }

    private static Properties buildKafkaProperties(Properties app) {
        Properties props = new Properties();
        props.put("bootstrap.servers", app.getProperty("bootstrap.servers"));
        props.put("acks", app.getProperty("acks", "1"));
        props.put("retries", app.getProperty("retries", "3"));
        props.put("batch.size", app.getProperty("batch.size", "16384"));
        props.put("linger.ms", app.getProperty("linger.ms", "0"));
        props.put("buffer.memory", app.getProperty("buffer.memory", "33554432"));
        props.put("client.id", app.getProperty("client.id", "airline-log-producer"));
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        return props;
    }

    private static Properties loadDefaultAppProperties() {
        Properties p = new Properties();
        p.setProperty("bootstrap.servers", "localhost:9092");
        p.setProperty("topic", "airline_log_topic");
        p.setProperty("input.file", "data/experiment_data_sample.txt");
        p.setProperty("input.encoding", "UTF-8");
        p.setProperty("send.interval.ms", "200");
        p.setProperty("loop.count", "1");
        p.setProperty("acks", "1");
        p.setProperty("retries", "3");
        p.setProperty("client.id", "airline-log-producer");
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

    private static String trimBom(String s) {
        if (s != null && s.length() > 0 && s.charAt(0) == '\ufeff') {
            return s.substring(1);
        }
        return s;
    }

    private static void printUsageAndExit() {
        System.out.println("Usage:");
        System.out.println("  java com.college.experiment.producer.AirlineLogProducer \\");
        System.out.println("    --config config/producer.properties");
        System.out.println();
        System.out.println("Common overrides:");
        System.out.println("  --bootstrap.servers localhost:9092 --topic airline_log_topic \\");
        System.out.println("  --input.file data/experiment_data_sample.txt --send.interval.ms 200 --loop.count 1");
        System.exit(0);
    }

    private static class SendResult {
        private final long sent;
        private final long skipped;

        private SendResult(long sent, long skipped) {
            this.sent = sent;
            this.skipped = skipped;
        }
    }
}
