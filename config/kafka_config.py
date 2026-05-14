# -*- coding: utf-8 -*-
"""
Kafka配置 - 适配bigdata-stack集群环境

集群Kafka地址:
- 内部(Docker内): kafka1:9092, kafka2:9092
- 外部(主机访问): localhost:29092, localhost:29093
"""
import os


class KafkaConfig:
    """Kafka配置"""

    # Kafka服务器地址
    # 外部访问使用 localhost:29092,localhost:29093
    # Docker内部使用 kafka1:9092,kafka2:9092
    BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:29092,localhost:29093').split(',')

    # ==================== Topic配置 ====================
    # 原始新闻数据Topic (Mock数据生成器 -> Kafka)
    RAW_NEWS_TOPIC = os.getenv('KAFKA_RAW_TOPIC', 'news-raw')

    # 分类结果Topic (Flink处理后 -> Kafka)
    CLASSIFIED_TOPIC = os.getenv('KAFKA_CLASSIFIED_TOPIC', 'news-classified')

    # 兼容旧版本
    NEWS_TOPIC = RAW_NEWS_TOPIC

    # ==================== 消费者组 ====================
    # Flink消费者组
    FLINK_CONSUMER_GROUP = 'flink-news-processor'

    # API消费者组
    API_CONSUMER_GROUP = 'api-news-consumer'

    # ==================== 生产者配置 ====================
    PRODUCER_CONFIG = {
        'bootstrap_servers': BOOTSTRAP_SERVERS,
        'acks': 'all',
        'retries': 3,
        'max_in_flight_requests_per_connection': 1,
        'compression_type': 'gzip'
    }

    # ==================== 消费者配置 ====================
    CONSUMER_CONFIG = {
        'bootstrap_servers': BOOTSTRAP_SERVERS,
        'group_id': FLINK_CONSUMER_GROUP,
        'auto_offset_reset': 'earliest',
        'enable_auto_commit': True,
        'max_poll_records': 100
    }

    # ==================== 其他配置 ====================
    # 模拟数据发送间隔(秒)
    SEND_INTERVAL = float(os.getenv('KAFKA_SEND_INTERVAL', 0.5))

    # 分区数
    NUM_PARTITIONS = int(os.getenv('KAFKA_NUM_PARTITIONS', 2))

    # 副本因子 (你的集群有2个Kafka节点)
    REPLICATION_FACTOR = int(os.getenv('KAFKA_REPLICATION_FACTOR', 2))
