#!/bin/bash
# 启动Flink集群

echo "启动Flink集群..."

docker-compose up -d flink-jobmanager flink-taskmanager

echo "等待Flink启动..."
sleep 5

echo "Flink Web UI: http://localhost:8081"
echo "Flink启动完成!"
