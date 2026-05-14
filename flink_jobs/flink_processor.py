# -*- coding: utf-8 -*-
"""
Flink流处理器 - 从Kafka消费新闻，调用ML模型分类，存储到Redis/Hive

数据流:
Kafka(news-raw) → Flink预处理 → ML模型分类 → Redis(实时) + Hive(历史) → Kafka(news-classified)

这是整个系统的核心处理组件！
"""
import os
import sys
import json
import time
import threading
import uuid
from datetime import datetime
from typing import Dict, List, Optional, Callable
from dataclasses import dataclass, asdict
from collections import defaultdict

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.kafka_config import KafkaConfig
from config.model_config import ModelConfig


@dataclass
class ClassifiedNewsEvent:
    """分类后的新闻事件"""
    event_id: str
    content: str
    actual_label: str  # 真实标签(用于验证)
    predicted_label: str  # 预测标签
    confidence: float  # 置信度
    probabilities: Dict[str, float]  # 各类别概率
    is_correct: bool  # 是否正确
    process_time_ms: float  # 处理耗时
    timestamp: str  # 处理时间戳
    source: str = ""

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)


class RealtimeStats:
    """实时统计数据(线程安全)"""

    def __init__(self):
        self._lock = threading.Lock()
        self.reset()

    def reset(self):
        with self._lock:
            self.total_processed = 0
            self.correct_count = 0
            self.category_counts = defaultdict(int)
            self.category_correct = defaultdict(int)
            self.recent_events = []
            self.start_time = None
            self.last_update = None

    def update(self, event: ClassifiedNewsEvent):
        with self._lock:
            if self.start_time is None:
                self.start_time = datetime.now()

            self.total_processed += 1
            self.category_counts[event.predicted_label] += 1

            if event.is_correct:
                self.correct_count += 1
                self.category_correct[event.actual_label] += 1

            # 保留最近20条
            self.recent_events.insert(0, {
                'id': event.event_id,
                'content': event.content[:50] + '...' if len(event.content) > 50 else event.content,
                'actual': event.actual_label,
                'predicted': event.predicted_label,
                'correct': event.is_correct,
                'confidence': round(event.confidence, 4)
            })
            if len(self.recent_events) > 20:
                self.recent_events = self.recent_events[:20]

            self.last_update = datetime.now()

    def get_stats(self) -> dict:
        with self._lock:
            accuracy = (self.correct_count / self.total_processed * 100) if self.total_processed > 0 else 0
            elapsed = (datetime.now() - self.start_time).total_seconds() if self.start_time else 0
            rate = self.total_processed / elapsed if elapsed > 0 else 0

            return {
                'total_processed': self.total_processed,
                'correct_count': self.correct_count,
                'accuracy': round(accuracy, 2),
                'processing_rate': round(rate, 1),
                'category_counts': dict(self.category_counts),
                'category_correct': dict(self.category_correct),
                'recent_events': list(self.recent_events),
                'start_time': self.start_time.isoformat() if self.start_time else None,
                'last_update': self.last_update.isoformat() if self.last_update else None
            }


class FlinkNewsProcessor:
    """
    Flink新闻流处理器

    功能:
    1. 从Kafka消费原始新闻
    2. 调用ML模型进行分类
    3. 保存到Redis(实时数据)
    4. 保存到Hive/PostgreSQL(历史数据)
    5. 发送分类结果到Kafka(news-classified)
    6. 通过回调通知WebSocket推送
    """

    def __init__(self, enable_redis: bool = True, enable_hive: bool = False):
        self.consumer = None
        self.producer = None
        self.classifier = None
        self.redis_client = None
        self.storage_service = None

        self.enable_redis = enable_redis
        self.enable_hive = enable_hive

        self.is_running = False
        self.stats = RealtimeStats()
        self.callbacks: List[Callable] = []

        self._event_count = 0

    def _init_classifier(self):
        """初始化ML分类器"""
        try:
            from ml_model.predict import NewsClassifier
            self.classifier = NewsClassifier()
            print("ML分类器加载成功")
        except Exception as e:
            print(f"ML分类器加载失败，使用简化分类器: {e}")
            from ml_model.predict import SimpleClassifier
            self.classifier = SimpleClassifier()

    def _init_redis(self):
        """初始化Redis连接"""
        if not self.enable_redis:
            return

        try:
            import redis
            from config.db_config import DBConfig
            self.redis_client = redis.Redis(
                host=DBConfig.REDIS_HOST,
                port=DBConfig.REDIS_PORT,
                db=DBConfig.REDIS_DB,
                password=DBConfig.REDIS_PASSWORD,
                decode_responses=True
            )
            self.redis_client.ping()
            print(f"Redis连接成功: {DBConfig.REDIS_HOST}:{DBConfig.REDIS_PORT}")
        except Exception as e:
            print(f"Redis连接失败: {e}")
            self.redis_client = None

    def _init_storage(self):
        """初始化Hive/PostgreSQL存储"""
        if not self.enable_hive:
            return

        try:
            from hive_analysis.storage_service import StorageService
            self.storage_service = StorageService(use_postgres=True, use_hive=False)
            self.storage_service.init()
            print("存储服务初始化成功")
        except Exception as e:
            print(f"存储服务初始化失败: {e}")
            self.storage_service = None

    def _init_kafka(self) -> bool:
        """初始化Kafka消费者和生产者"""
        try:
            from kafka import KafkaConsumer, KafkaProducer

            # 消费者 - 从news-raw读取
            self.consumer = KafkaConsumer(
                KafkaConfig.RAW_NEWS_TOPIC,
                bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
                group_id=KafkaConfig.FLINK_CONSUMER_GROUP,
                auto_offset_reset='latest',
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode('utf-8')),
                max_poll_records=10,
                consumer_timeout_ms=1000
            )

            # 生产者 - 发送到news-classified
            self.producer = KafkaProducer(
                bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all'
            )

            print(f"Kafka连接成功")
            print(f"  消费Topic: {KafkaConfig.RAW_NEWS_TOPIC}")
            print(f"  生产Topic: {KafkaConfig.CLASSIFIED_TOPIC}")
            return True

        except ImportError:
            print("需要安装kafka-python")
            return False
        except Exception as e:
            print(f"Kafka连接失败: {e}")
            return False

    def add_callback(self, callback: Callable):
        """添加回调(用于WebSocket推送)"""
        self.callbacks.append(callback)

    def remove_callback(self, callback: Callable):
        """移除回调"""
        if callback in self.callbacks:
            self.callbacks.remove(callback)

    def _notify_callbacks(self, event: ClassifiedNewsEvent):
        """通知所有回调"""
        stats = self.stats.get_stats()
        for callback in self.callbacks:
            try:
                callback(event.to_dict(), stats)
            except Exception as e:
                print(f"回调执行失败: {e}")

    def _process_message(self, message: dict) -> ClassifiedNewsEvent:
        """
        处理单条消息

        Args:
            message: Kafka消息内容

        Returns:
            分类后的事件
        """
        start_time = time.time()
        self._event_count += 1

        # 提取内容和真实标签
        content = message.get('content', '')
        actual_label = message.get('category', message.get('label', ''))
        event_id = message.get('event_id', f"event-{self._event_count:06d}")
        source = message.get('source', 'kafka')

        # 调用ML模型分类
        predicted_label = self.classifier.predict(content)

        # 获取概率分布
        probabilities = {}
        confidence = 0.5
        if hasattr(self.classifier, 'predict_proba'):
            proba_list = self.classifier.predict_proba(content)
            probabilities = {cat: prob for cat, prob in proba_list}
            confidence = proba_list[0][1] if proba_list else 0.5

        is_correct = predicted_label == actual_label
        process_time = (time.time() - start_time) * 1000

        return ClassifiedNewsEvent(
            event_id=event_id,
            content=content[:500],  # 截取
            actual_label=actual_label,
            predicted_label=predicted_label,
            confidence=confidence,
            probabilities=probabilities,
            is_correct=is_correct,
            process_time_ms=round(process_time, 2),
            timestamp=datetime.now().isoformat(),
            source=source
        )

    def _save_to_redis(self, event: ClassifiedNewsEvent):
        """保存到Redis(实时数据)"""
        if not self.redis_client:
            return

        try:
            # 1. 保存最近的事件列表
            self.redis_client.lpush('news:recent', event.to_json())
            self.redis_client.ltrim('news:recent', 0, 99)  # 保留最近100条

            # 2. 更新实时统计
            self.redis_client.incr('news:stats:total')
            if event.is_correct:
                self.redis_client.incr('news:stats:correct')
            self.redis_client.hincrby('news:stats:category', event.predicted_label, 1)

            # 3. 保存当前事件(用于前端获取)
            self.redis_client.set('news:current', event.to_json())
            self.redis_client.set('news:stats:updated', datetime.now().isoformat())

        except Exception as e:
            print(f"Redis保存失败: {e}")

    def _save_to_hive(self, event: ClassifiedNewsEvent):
        """保存到Hive/PostgreSQL(历史数据)"""
        if not self.storage_service:
            return

        try:
            from hive_analysis.storage_service import ClassificationRecord
            record = ClassificationRecord(
                content=event.content,
                actual_label=event.actual_label,
                predicted_label=event.predicted_label,
                confidence=event.confidence,
                probabilities=event.probabilities,
                is_correct=event.is_correct,
                process_time_ms=event.process_time_ms,
                created_at=datetime.now()
            )
            self.storage_service.save_record(record)
        except Exception as e:
            print(f"Hive保存失败: {e}")

    def _save_to_hbase(self, event: ClassifiedNewsEvent):
        """保存到HBase(快速随机查询)"""
        if not hasattr(self, 'hbase_store') or not self.hbase_store:
            return

        try:
            # 构造 HBase 数据
            hbase_data = {
                'event_id': event.event_id,
                'content': event.content,
                'actual': event.actual_label,
                'predicted': event.predicted_label,
                'confidence': event.confidence,
                'correct': event.is_correct,
                'timestamp': event.timestamp
            }
            self.hbase_store.put_classification_result(hbase_data)
        except Exception as e:
            print(f"HBase保存失败: {e}")

    def _send_to_kafka(self, event: ClassifiedNewsEvent):
        """发送分类结果到Kafka"""
        if not self.producer:
            return

        try:
            self.producer.send(
                KafkaConfig.CLASSIFIED_TOPIC,
                key=event.predicted_label,
                value=event.to_dict()
            )
        except Exception as e:
            print(f"Kafka发送失败: {e}")

    def start(self):
        """启动流处理"""
        print(f"\n{'='*60}")
        print(f"  Flink新闻流处理器启动")
        print(f"{'='*60}\n")

        # 初始化组件
        self._init_classifier()
        self._init_redis()
        self._init_storage()

        if not self._init_kafka():
            print("Kafka初始化失败，无法启动")
            return

        self.is_running = True
        self.stats.reset()

        print("\n开始处理消息...\n")

        try:
            while self.is_running:
                # 从Kafka拉取消息
                messages = self.consumer.poll(timeout_ms=1000)

                for tp, records in messages.items():
                    for record in records:
                        if not self.is_running:
                            break

                        # 处理消息
                        event = self._process_message(record.value)

                        # 更新统计
                        self.stats.update(event)

                        # 保存到Redis(实时)
                        if self.enable_redis:
                            self._save_to_redis(event)

                        # 保存到Hive(历史)
                        if self.enable_hive:
                            self._save_to_hive(event)

                        # 保存到HBase(如果已初始化)
                        if hasattr(self, 'hbase_store') and self.hbase_store:
                            self._save_to_hbase(event)

                        # 发送到Kafka(分类结果)
                        self._send_to_kafka(event)

                        # 通知回调(WebSocket)
                        self._notify_callbacks(event)

                        # 打印进度
                        if self.stats.total_processed % 100 == 0:
                            stats = self.stats.get_stats()
                            print(f"已处理 {stats['total_processed']} 条, "
                                  f"准确率: {stats['accuracy']}%, "
                                  f"速率: {stats['processing_rate']} 条/秒")

        except KeyboardInterrupt:
            print("\n收到中断信号...")
        finally:
            self.stop()

    def stop(self):
        """停止处理"""
        self.is_running = False

        if self.consumer:
            self.consumer.close()
        if self.producer:
            self.producer.flush()
            self.producer.close()
        if self.storage_service:
            self.storage_service.close()

        stats = self.stats.get_stats()
        print(f"\n流处理已停止")
        print(f"共处理 {stats['total_processed']} 条, 准确率: {stats['accuracy']}%")

    def get_stats(self) -> dict:
        """获取统计数据"""
        return self.stats.get_stats()


# 全局处理器实例
_processor: Optional[FlinkNewsProcessor] = None


def get_flink_processor(enable_redis: bool = True, enable_hive: bool = False) -> FlinkNewsProcessor:
    """获取处理器实例"""
    global _processor
    if _processor is None:
        _processor = FlinkNewsProcessor(enable_redis=enable_redis, enable_hive=enable_hive)
    return _processor


if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description='Flink新闻流处理器')
    parser.add_argument('--redis', action='store_true', help='启用Redis存储')
    parser.add_argument('--hive', action='store_true', help='启用Hive存储')

    args = parser.parse_args()

    processor = FlinkNewsProcessor(
        enable_redis=args.redis,
        enable_hive=args.hive
    )

    try:
        processor.start()
    except KeyboardInterrupt:
        print("\n中断...")
    finally:
        processor.stop()
