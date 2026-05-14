#!/bin/bash
# 启动所有服务

echo "================================================"
echo "    新闻分类大数据平台 - 启动脚本"
echo "================================================"

cd "$(dirname "$0")/.."

# 启动基础设施
echo "[1/4] 启动基础设施服务..."
docker-compose up -d zookeeper kafka redis mysql

echo "等待服务启动..."
sleep 15

# 创建Kafka Topics
echo "[2/4] 创建Kafka Topics..."
docker exec news-kafka kafka-topics --create \
    --topic news-raw \
    --bootstrap-server localhost:9092 \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists 2>/dev/null

docker exec news-kafka kafka-topics --create \
    --topic news-classified \
    --bootstrap-server localhost:9092 \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists 2>/dev/null

# 启动Flink
echo "[3/4] 启动Flink集群..."
docker-compose up -d flink-jobmanager flink-taskmanager

# 启动API
echo "[4/4] 启动API服务..."
docker-compose up -d api

echo ""
echo "================================================"
echo "    所有服务启动完成!"
echo "================================================"
echo ""
echo "服务地址:"
echo "  - API服务:     http://localhost:8000"
echo "  - API文档:     http://localhost:8000/docs"
echo "  - 可视化大屏:  打开 visualization/frontend/index.html"
echo "  - Flink UI:    http://localhost:8081"
echo "  - Kafka:       localhost:9092"
echo ""
echo "查看日志: docker-compose logs -f"
echo "停止服务: docker-compose down"
echo ""
