#!/bin/bash
cd "$(dirname "$0")/.."

if [ ! -f "target/module2-kafka-consumer-1.0.0.jar" ]; then
    echo "JAR file not found. Building first..."
    bash bin/build.sh
fi

java -jar target/module2-kafka-consumer-1.0.0.jar "$@"