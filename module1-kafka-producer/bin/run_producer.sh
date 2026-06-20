#!/bin/sh
set -e
cd "$(dirname "$0")/.."

JAR="target/module1-kafka-producer-1.0.0.jar"
if [ ! -f "$JAR" ]; then
  echo "Jar not found. Run: sh bin/build.sh"
  exit 1
fi

java -jar "$JAR" --config config/producer.properties "$@"
