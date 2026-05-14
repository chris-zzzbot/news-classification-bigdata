#!/bin/bash
# 启动Kafka服务

echo "启动Zookeeper和Kafka..."

docker-compose up -d zookeeper kafka

echo "等待Kafka启动..."
sleep 10

# 创建Topic
docker exec news-kafka kafka-topics --create \
    --topic news-raw \
    --bootstrap-server localhost:9092 \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

docker exec news-kafka kafka-topics --create \
    --topic news-classified \
    --bootstrap-server localhost:9092 \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

echo "Kafka Topics:"
docker exec news-kafka kafka-topics --list --bootstrap-server localhost:9092

echo "Kafka启动完成!"
