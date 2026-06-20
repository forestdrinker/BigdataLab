#!/bin/bash
cd "$(dirname "$0")/.."

if [ -n "$KAFKA_HOME" ]; then
    echo "Using KAFKA_HOME: $KAFKA_HOME"
    mkdir -p target/classes
    javac -d target/classes \
        -cp "$KAFKA_HOME/libs/*" \
        src/main/java/com/college/experiment/consumer/AirlineLogConsumer.java
    jar cvfe target/module2-kafka-consumer-1.0.0.jar com.college.experiment.consumer.AirlineLogConsumer -C target/classes .
else
    echo "Using Maven to build..."
    mvn clean package -DskipTests
fi

echo "Build completed. Output: target/module2-kafka-consumer-1.0.0.jar"