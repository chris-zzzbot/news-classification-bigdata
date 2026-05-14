# -*- coding: utf-8 -*-
"""
完整数据流启动脚本

启动顺序:
1. Kafka Producer - 从数据集读取数据,模拟实时发送到Kafka
2. Kafka Consumer - 消费数据并调用模型分类
3. API Server - 提供REST API和WebSocket实时推送

使用方式:
    python start_streaming.py --mode all      # 启动所有组件
    python start_streaming.py --mode producer # 只启动生产者
    python start_streaming.py --mode consumer # 只启动消费者
    python start_streaming.py --mode api      # 只启动API服务
"""
import os
import sys
import time
import argparse
import threading
from datetime import datetime

sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from config.kafka_config import KafkaConfig
from config.model_config import ModelConfig


def check_kafka_connection():
    """检查Kafka连接"""
    print("\n" + "=" * 60)
    print("  检查 Kafka 连接")
    print("=" * 60)

    try:
        from kafka import KafkaProducer
        from kafka.errors import NoBrokersAvailable

        print(f"尝试连接: {KafkaConfig.BOOTSTRAP_SERVERS}")

        producer = KafkaProducer(
            bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
            request_timeout_ms=5000,
            api_version_auto_timeout_ms=5000
        )
        producer.close()
        print("Kafka 连接成功!")
        return True

    except NoBrokersAvailable:
        print("错误: 无法连接到 Kafka Broker")
        print("请确保:")
        print("  1. Docker 集群已启动: cd /home/pan/bigdata-stack && docker-compose up -d")
        print("  2. Kafka 服务正在运行: docker ps | grep kafka")
        return False
    except ImportError:
        print("错误: 需要安装 kafka-python")
        print("  pip install kafka-python")
        return False
    except Exception as e:
        print(f"连接失败: {e}")
        return False


def start_producer(source='test', interval=0.5, max_events=None):
    """启动 Kafka 生产者"""
    print("\n" + "=" * 60)
    print("  启动 Kafka Producer")
    print("=" * 60)

    from kafka_module.producer import NewsKafkaProducer

    producer = NewsKafkaProducer()

    def on_sent(event, count):
        if count <= 5 or count % 50 == 0:
            print(f"[{count}] 发送: [{event.category}] {event.content[:40]}...")

    try:
        producer.start_producing(
            mode='real',
            source=source,
            interval=interval,
            max_events=max_events,
            callback=on_sent
        )
    except KeyboardInterrupt:
        print("\n生产者停止")
    finally:
        producer.close()


def start_consumer(max_messages=None):
    """启动 Kafka 消费者 (带分类)"""
    print("\n" + "=" * 60)
    print("  启动 Kafka Consumer (带分类)")
    print("=" * 60)

    from kafka_module.consumer import NewsConsumer
    from ml_model.predict import NewsClassifier, SimpleClassifier

    # 加载分类器
    try:
        classifier = NewsClassifier()
        if not classifier.is_loaded():
            print("深度学习模型未加载，使用简化分类器")
            classifier = SimpleClassifier()
    except Exception as e:
        print(f"模型加载失败，使用简化分类器: {e}")
        classifier = SimpleClassifier()

    consumer = NewsConsumer()

    try:
        consumer.connect()
        consumer.consume_with_classification(classifier, max_messages=max_messages)
    except KeyboardInterrupt:
        print("\n消费者停止")
    finally:
        consumer.close()


def start_realtime_consumer():
    """启动实时流消费者 - 消费Kafka数据并推送到WebSocket"""
    print("\n" + "=" * 60)
    print("  启动实时流消费者")
    print("=" * 60)

    import json
    import asyncio
    from kafka import KafkaConsumer
    from ml_model.predict import NewsClassifier, SimpleClassifier
    from flink_jobs.realtime_stream import get_stream_processor

    # 加载分类器
    try:
        classifier = NewsClassifier()
        if not classifier.is_loaded():
            classifier = SimpleClassifier()
            print("使用简化分类器")
    except:
        classifier = SimpleClassifier()
        print("使用简化分类器")

    # 获取流处理器
    processor = get_stream_processor()
    processor.classifier = classifier

    # 创建 Kafka 消费者
    consumer = KafkaConsumer(
        KafkaConfig.RAW_NEWS_TOPIC,
        bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
        group_id='realtime-stream-processor',
        auto_offset_reset='latest',
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )

    print(f"开始消费 Topic: {KafkaConfig.RAW_NEWS_TOPIC}")
    print(f"Kafka Servers: {KafkaConfig.BOOTSTRAP_SERVERS}")

    count = 0
    try:
        for message in consumer:
            data = message.value
            content = data.get('content', '')
            category = data.get('category', 'unknown')

            # 处理事件
            event = processor.process_single(content, category)

            count += 1
            status = 'OK' if event.is_correct else 'WRONG'

            if count <= 10 or count % 50 == 0:
                print(f"[{count}] {event.actual_label} -> {event.predicted_label} "
                      f"({status}) 准确率: {processor.stats.accuracy}%")

    except KeyboardInterrupt:
        print(f"\n消费结束，共处理 {count} 条")
    finally:
        consumer.close()


def start_api_server():
    """启动 API 服务器"""
    print("\n" + "=" * 60)
    print("  启动 API Server")
    print("=" * 60)

    import uvicorn
    uvicorn.run("api.main:app", host="0.0.0.0", port=8000, reload=False)


def start_all_async(source='test', interval=0.5, max_events=None):
    """启动 API 服务器，等待用户通过前端控制流处理"""
    print("\n" + "=" * 60)
    print("  启动 API 服务器")
    print("=" * 60)

    # 启动 API 服务 (后台线程)
    api_thread = threading.Thread(target=start_api_server, daemon=True)
    api_thread.start()

    time.sleep(3)  # 等待 API 启动

    import requests

    # 等待 API 服务就绪（最多等待30秒）
    print("等待 API 服务就绪...")
    for i in range(30):
        try:
            resp = requests.get('http://localhost:8000/health', timeout=2)
            if resp.status_code == 200:
                print("API 服务已就绪")
                break
        except:
            pass
        time.sleep(1)
        if i % 5 == 4:
            print(f"  等待中... ({i+1}秒)")
    else:
        print("API 服务启动超时，请检查日志")
        return

    print("\n" + "=" * 60)
    print("  系统已启动!")
    print("  - 前端大屏: http://localhost:8000/static/index.html")
    print("  - API 文档: http://localhost:8000/docs")
    print("")
    print("  请在前端页面点击【启动流处理】按钮开始处理数据")
    print("  按 Ctrl+C 停止服务器")
    print("=" * 60)

    # 保持主线程运行
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n正在停止...")


def main():
    parser = argparse.ArgumentParser(description='新闻分类数据流启动器')
    parser.add_argument('--mode', choices=['all', 'producer', 'consumer', 'realtime', 'api', 'check'],
                        default='all', help='启动模式')
    parser.add_argument('--source', default='test', help='数据源: train/test/val/all')
    parser.add_argument('--interval', type=float, default=0.5, help='发送间隔(秒)')
    parser.add_argument('--max', type=int, default=None, help='最大事件数')

    args = parser.parse_args()

    print("\n" + "=" * 60)
    print("  新闻分类大数据流处理平台")
    print("=" * 60)
    print(f"  时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"  模式: {args.mode}")
    print(f"  Kafka: {KafkaConfig.BOOTSTRAP_SERVERS}")
    print("=" * 60)

    # 检查 Kafka 连接 (只有需要 Kafka 的模式才检查)
    if args.mode in ['producer', 'consumer', 'realtime', 'check']:
        if not check_kafka_connection():
            print("\n请先启动 Kafka 集群后重试")
            sys.exit(1)

    # 根据模式启动
    if args.mode == 'check':
        print("\nKafka 连接检查通过!")

    elif args.mode == 'producer':
        start_producer(source=args.source, interval=args.interval, max_events=args.max)

    elif args.mode == 'consumer':
        start_consumer(max_messages=args.max)

    elif args.mode == 'realtime':
        start_realtime_consumer()

    elif args.mode == 'api':
        start_api_server()

    elif args.mode == 'all':
        start_all_async(source=args.source, interval=args.interval, max_events=args.max)


if __name__ == '__main__':
    main()
