#!/bin/sh
set -e
cd "$(dirname "$0")/.."

if command -v mvn >/dev/null 2>&1; then
  echo "Building with Maven..."
  mvn -q -DskipTests package
  echo "OK: target/module1-kafka-producer-1.0.0.jar"
else
  if [ -z "$KAFKA_HOME" ]; then
    echo "ERROR: Maven not found and KAFKA_HOME is not set."
    echo "Set KAFKA_HOME to your Kafka installation directory, then retry."
    exit 1
  fi
  echo "Building with javac and Kafka jars from $KAFKA_HOME/libs..."
  mkdir -p target/classes
  javac -encoding UTF-8 -source 1.7 -target 1.7 \
    -cp "$KAFKA_HOME/libs/*" \
    -d target/classes \
    src/main/java/com/college/experiment/producer/AirlineLogProducer.java
  (cd target/classes && jar cfe ../module1-kafka-producer-1.0.0.jar \
    com.college.experiment.producer.AirlineLogProducer .)
  echo "OK: target/module1-kafka-producer-1.0.0.jar"
fi
