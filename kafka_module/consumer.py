# -*- coding: utf-8 -*-
"""
Kafka消费者 - 消费新闻数据并进行分类
"""
import json
import os
import sys
from datetime import datetime
from typing import Callable, Optional
from kafka import KafkaConsumer
from kafka.errors import KafkaError

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.kafka_config import KafkaConfig


class NewsConsumer:
    """新闻数据Kafka消费者"""

    def __init__(self, group_id: str = None):
        self.consumer = None
        self.topic = KafkaConfig.NEWS_TOPIC
        self.group_id = group_id or KafkaConfig.CONSUMER_CONFIG['group_id']
        self.message_handler = None

    def connect(self):
        """连接Kafka"""
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
                group_id=self.group_id,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode('utf-8'))
            )
            print(f"消费者已连接到Kafka")
            print(f"Topic: {self.topic}")
            print(f"Group ID: {self.group_id}")
        except KafkaError as e:
            print(f"Kafka连接失败: {e}")
            raise

    def set_handler(self, handler: Callable):
        """
        设置消息处理函数

        Args:
            handler: 消息处理回调函数
        """
        self.message_handler = handler

    def consume(self, max_messages: int = None, callback: Callable = None):
        """
        消费消息

        Args:
            max_messages: 最大消费消息数
            callback: 消息处理回调函数
        """
        if self.consumer is None:
            self.connect()

        handler = callback or self.message_handler

        print("开始消费消息...")
        count = 0
        try:
            for message in self.consumer:
                data = message.value

                # 调用处理函数
                if handler:
                    handler(data)

                count += 1
                # 每100条打印一次进度
                if count % 100 == 0:
                    print(f"已消费 {count} 条消息")

                if max_messages and count >= max_messages:
                    break

        except KeyboardInterrupt:
            print("\n用户中断消费")
        finally:
            print(f"消费完成，共 {count} 条消息")

    def consume_with_classification(self, classifier, max_messages: int = None):
        """
        消费消息并进行分类

        Args:
            classifier: 分类器实例
            max_messages: 最大消费消息数
        """
        def classify_handler(data):
            content = data.get('content', '')
            if content:
                predicted_label = classifier.predict(content)
                actual_label = data.get('label', 'N/A')
                match = '✓' if predicted_label == actual_label else '✗'
                return f"预测: {predicted_label}, 实际: {actual_label} {match}"
            return None

        self.consume(max_messages=max_messages, callback=classify_handler)

    def close(self):
        """关闭消费者"""
        if self.consumer:
            self.consumer.close()
            print("消费者已关闭")


class ClassifiedNewsConsumer(NewsConsumer):
    """分类结果消费者"""

    def __init__(self, group_id: str = None):
        super().__init__(group_id)
        self.topic = KafkaConfig.CLASSIFIED_TOPIC

    def consume_and_store(self, storage_handler: Callable, max_messages: int = None):
        """
        消费分类结果并存储

        Args:
            storage_handler: 存储处理函数
            max_messages: 最大消费消息数
        """
        self.consume(max_messages=max_messages, callback=storage_handler)


if __name__ == '__main__':
    consumer = NewsConsumer()
    try:
        consumer.connect()
        # 消费10条消息
        consumer.consume(max_messages=10)
    except KeyboardInterrupt:
        print("\n用户中断")
    finally:
        consumer.close()
