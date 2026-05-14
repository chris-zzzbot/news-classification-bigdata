# -*- coding: utf-8 -*-
"""
Kafka生产者 - 将模拟新闻数据发送到Kafka
数据流: Mock数据生成器 → Kafka Producer → Kafka Topic (news-raw)
"""
import os
import sys
import json
import time
import threading
from typing import Optional, Callable
from datetime import datetime

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.kafka_config import KafkaConfig


class NewsKafkaProducer:
    """
    新闻Kafka生产者

    负责:
    1. 从Mock数据生成器获取新闻数据
    2. 将数据序列化后发送到Kafka Topic
    3. 支持多种数据源模式
    """

    def __init__(self):
        self.producer = None
        self.is_running = False
        self.generator = None
        self.sent_count = 0
        self._lock = threading.Lock()

    def _init_generator(self):
        """初始化Mock数据生成器"""
        if self.generator is None:
            from data_collection.mock_data_generator import MockDataGenerator
            self.generator = MockDataGenerator()

    def connect(self) -> bool:
        """连接Kafka"""
        try:
            from kafka import KafkaProducer

            self.producer = KafkaProducer(
                bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',  # 确保消息被所有副本接收
                retries=3,
                max_in_flight_requests_per_connection=1,
                compression_type='gzip'
            )
            print(f"Kafka Producer连接成功: {KafkaConfig.BOOTSTRAP_SERVERS}")
            return True

        except ImportError:
            print("需要安装kafka-python: pip install kafka-python")
            return False
        except Exception as e:
            print(f"Kafka连接失败: {e}")
            return False

    def send_event(self, event, topic: str = None) -> bool:
        """
        发送单条新闻事件到Kafka

        Args:
            event: 新闻事件 (MockNewsEvent或dict)
            topic: Kafka topic (默认使用配置的RAW_NEWS_TOPIC)
        """
        if not self.producer:
            if not self.connect():
                return False

        topic = topic or KafkaConfig.RAW_NEWS_TOPIC

        try:
            # 转换为dict
            if hasattr(event, 'to_dict'):
                event_dict = event.to_dict()
                key = event.category
            else:
                event_dict = event
                key = event.get('category', event.get('label', 'unknown'))

            # 使用类别作为key，确保同类别消息进入同一分区
            future = self.producer.send(
                topic=topic,
                key=key,
                value=event_dict
            )

            # 等待发送完成
            record_metadata = future.get(timeout=10)

            with self._lock:
                self.sent_count += 1

            return True

        except Exception as e:
            print(f"发送消息失败: {e}")
            return False

    def start_producing(
        self,
        mode: str = 'real',
        source: str = 'test',
        interval: float = 0.5,
        max_events: int = None,
        callback: Callable = None
    ):
        """
        开始持续生产新闻数据到Kafka

        Args:
            mode: 数据生成模式 ('real', 'template', 'mixed')
            source: 数据源 ('train', 'test', 'val', 'all')
            interval: 发送间隔(秒)
            max_events: 最大发送数量
            callback: 发送成功后的回调函数
        """
        if not self.producer:
            if not self.connect():
                print("无法连接Kafka，启动失败")
                return

        self._init_generator()
        self.is_running = True
        self.sent_count = 0
        start_time = time.time()

        print(f"\n{'='*60}")
        print(f"  Kafka Producer 启动")
        print(f"  Topic: {KafkaConfig.RAW_NEWS_TOPIC}")
        print(f"  模式: {mode}, 数据源: {source}")
        print(f"  发送间隔: {interval}秒")
        print(f"{'='*60}\n")

        try:
            for event in self.generator.generate_stream(
                mode=mode,
                source=source,
                interval=interval,
                max_events=max_events
            ):
                if not self.is_running:
                    break

                success = self.send_event(event)

                if success:
                    if callback:
                        callback(event, self.sent_count)

                    if self.sent_count % 100 == 0:
                        elapsed = time.time() - start_time
                        rate = self.sent_count / elapsed if elapsed > 0 else 0
                        print(f"已发送 {self.sent_count} 条消息 (速率: {rate:.1f} 条/秒)")

        except KeyboardInterrupt:
            print("\n收到中断信号...")
        finally:
            self.stop()

        elapsed = time.time() - start_time
        print(f"\n生产结束: 共发送 {self.sent_count} 条消息, 耗时 {elapsed:.1f}秒")

    def stop(self):
        """停止生产"""
        self.is_running = False
        if self.producer:
            self.producer.flush()
            print("Producer已停止，缓冲区已刷新")

    def close(self):
        """关闭连接"""
        self.stop()
        if self.producer:
            self.producer.close()
            self.producer = None
            print("Kafka Producer连接已关闭")


class AsyncNewsProducer:
    """
    异步新闻生产者 - 可在后台线程运行
    """

    def __init__(self):
        self.producer = NewsKafkaProducer()
        self._thread: Optional[threading.Thread] = None

    def start_async(
        self,
        mode: str = 'real',
        source: str = 'test',
        interval: float = 0.5,
        max_events: int = None
    ):
        """在后台线程启动生产者"""
        if self._thread and self._thread.is_alive():
            print("生产者已在运行中")
            return False

        self._thread = threading.Thread(
            target=self.producer.start_producing,
            kwargs={
                'mode': mode,
                'source': source,
                'interval': interval,
                'max_events': max_events
            },
            daemon=True
        )
        self._thread.start()
        print("后台生产者已启动")
        return True

    def stop(self):
        """停止生产者"""
        self.producer.stop()
        if self._thread:
            self._thread.join(timeout=5)
            print("后台生产者已停止")

    def get_stats(self) -> dict:
        """获取统计信息"""
        return {
            'sent_count': self.producer.sent_count,
            'is_running': self.producer.is_running
        }


# 兼容旧版本的类名
NewsProducer = NewsKafkaProducer


if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description='Kafka新闻生产者')
    parser.add_argument('--mode', choices=['real', 'template', 'mixed'], default='real',
                        help='数据生成模式')
    parser.add_argument('--source', default='test', help='数据源')
    parser.add_argument('--interval', type=float, default=0.5, help='发送间隔(秒)')
    parser.add_argument('--max', type=int, default=None, help='最大发送数量')

    args = parser.parse_args()

    producer = NewsKafkaProducer()

    def on_sent(event, count):
        print(f"[{count}] 已发送: [{event.category}] {event.content[:30]}...")

    try:
        producer.start_producing(
            mode=args.mode,
            source=args.source,
            interval=args.interval,
            max_events=args.max,
            callback=on_sent
        )
    except KeyboardInterrupt:
        print("\n中断...")
    finally:
        producer.close()
