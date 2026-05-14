# -*- coding: utf-8 -*-
"""
实时流处理服务 - 整合数据流、模型分类、WebSocket推送、数据存储

适配天池新闻分类数据集:
- 文本为空格分隔的数字ID序列
- 14个分类类别

功能:
1. 读取数据集，模拟实时事件流
2. 调用训练好的模型进行分类
3. 通过WebSocket实时推送分类结果到前端
4. 维护实时统计数据
5. 将分类结果存储到Redis/PostgreSQL
"""
import asyncio
import json
import os
import sys
import time
import random
import threading
import uuid
from datetime import datetime
from typing import List, Dict, Optional, Callable
from collections import defaultdict
from dataclasses import dataclass, asdict
from queue import Queue

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.model_config import ModelConfig
from data_collection.data_loader import DataLoader
from ml_model.predict import NewsClassifier


@dataclass
class NewsEvent:
    """新闻事件"""
    id: str
    content: str  # 空格分隔的数字ID序列
    actual_label: str  # 真实类别名称
    actual_label_id: int  # 真实类别ID
    predicted_label: str = ""
    predicted_label_id: int = -1
    confidence: float = 0.0
    is_correct: bool = False
    timestamp: str = ""
    process_time_ms: float = 0.0


@dataclass
class RealtimeStats:
    """实时统计数据"""
    total_processed: int = 0
    correct_count: int = 0
    accuracy: float = 0.0
    category_counts: Dict[str, int] = None
    category_correct: Dict[str, int] = None
    recent_events: List[Dict] = None
    processing_rate: float = 0.0
    start_time: str = ""
    last_update: str = ""

    def __post_init__(self):
        if self.category_counts is None:
            self.category_counts = {cat: 0 for cat in ModelConfig.CATEGORIES}
        if self.category_correct is None:
            self.category_correct = {cat: 0 for cat in ModelConfig.CATEGORIES}
        if self.recent_events is None:
            self.recent_events = []


class RealtimeStreamProcessor:
    """实时流处理器"""

    def __init__(self, enable_storage: bool = False):
        """
        初始化流处理器

        Args:
            enable_storage: 是否启用数据存储
        """
        self.data_loader = DataLoader()
        self.classifier = None
        self.stats = RealtimeStats()
        self.is_running = False
        self.callbacks: List[Callable] = []
        self._lock = threading.Lock()
        self._event_count = 0
        self._start_time = None
        self._batch_id = None

        # 存储服务
        self.enable_storage = enable_storage
        self.storage_service = None
        if enable_storage:
            self._init_storage()

    def _init_storage(self):
        """初始化存储服务"""
        try:
            from hive_analysis.storage_service import StorageService
            self.storage_service = StorageService(use_postgres=True, use_hive=False)
            self.storage_service.init()
            print("存储服务初始化成功")
        except Exception as e:
            print(f"存储服务初始化失败: {e}")
            self.storage_service = None

    def load_classifier(self):
        """加载分类器"""
        try:
            self.classifier = NewsClassifier()
            if self.classifier.is_loaded():
                print("深度学习模型加载成功")
            else:
                print("模型未加载，请先训练模型")
                self.classifier = None
        except Exception as e:
            print(f"分类器加载失败: {e}")
            self.classifier = None

    def add_callback(self, callback: Callable):
        """添加事件回调函数"""
        self.callbacks.append(callback)

    def remove_callback(self, callback: Callable):
        """移除回调函数"""
        if callback in self.callbacks:
            self.callbacks.remove(callback)

    def _notify_callbacks(self, event: NewsEvent):
        """通知所有回调"""
        # 转换为前端期望的格式
        event_dict = {
            'id': event.id,
            'content': event.content[:80] + '...' if len(event.content) > 80 else event.content,
            'actual': event.actual_label,
            'predicted': event.predicted_label,
            'correct': event.is_correct,
            'confidence': event.confidence,
            'process_time_ms': event.process_time_ms
        }
        stats = self.get_stats()
        for callback in self.callbacks:
            try:
                callback(event_dict, stats)
            except Exception as e:
                print(f"回调执行失败: {e}")

    def process_single(self, content: str, actual_label: str) -> NewsEvent:
        """
        处理单条新闻

        Args:
            content: 新闻内容 (空格分隔的数字)
            actual_label: 实际标签名称

        Returns:
            处理后的新闻事件
        """
        start_time = time.time()

        # 生成事件ID
        self._event_count += 1
        event_id = f"news-{self._event_count:06d}"

        # 获取真实类别ID
        actual_label_id = ModelConfig.CATEGORY_TO_ID.get(actual_label, -1)

        # 调用模型分类
        if self.classifier and self.classifier.is_loaded():
            result = self.classifier.predict_with_label(content, actual_label)
            predicted_label = result['predicted_label']
            predicted_label_id = result['predicted_id']
            confidence = result['confidence']
            is_correct = result['correct']
        else:
            # 无模型时随机预测
            predicted_label_id = random.randint(0, ModelConfig.NUM_CLASSES - 1)
            predicted_label = ModelConfig.CATEGORIES[predicted_label_id]
            confidence = random.uniform(0.5, 0.9)
            is_correct = (predicted_label == actual_label)

        process_time = (time.time() - start_time) * 1000  # 毫秒

        event = NewsEvent(
            id=event_id,
            content=content[:200],  # 只保留前200字符
            actual_label=actual_label,
            actual_label_id=actual_label_id,
            predicted_label=predicted_label,
            predicted_label_id=predicted_label_id,
            confidence=confidence,
            is_correct=is_correct,
            timestamp=datetime.now().isoformat(),
            process_time_ms=round(process_time, 2)
        )

        # 更新统计
        self._update_stats(event)

        return event

    def _update_stats(self, event: NewsEvent):
        """更新统计数据"""
        with self._lock:
            self.stats.total_processed += 1

            # 按实际标签统计总数（用于计算各类别准确率）
            self.stats.category_counts[event.actual_label] = \
                self.stats.category_counts.get(event.actual_label, 0) + 1

            # 按实际标签统计正确数
            if event.is_correct:
                self.stats.correct_count += 1
                self.stats.category_correct[event.actual_label] = \
                    self.stats.category_correct.get(event.actual_label, 0) + 1

            # 计算准确率
            if self.stats.total_processed > 0:
                self.stats.accuracy = round(
                    self.stats.correct_count / self.stats.total_processed * 100, 2
                )

            # 计算处理速率
            if self._start_time:
                elapsed = time.time() - self._start_time
                if elapsed > 0:
                    self.stats.processing_rate = round(self.stats.total_processed / elapsed, 1)

            # 保留最近的事件(最多20条)
            event_summary = {
                'id': event.id,
                'content': event.content[:80] + '...' if len(event.content) > 80 else event.content,
                'actual': event.actual_label,
                'predicted': event.predicted_label,
                'correct': event.is_correct,
                'confidence': round(event.confidence, 4),
                'time': event.timestamp
            }
            self.stats.recent_events.insert(0, event_summary)
            if len(self.stats.recent_events) > 20:
                self.stats.recent_events = self.stats.recent_events[:20]

            self.stats.last_update = datetime.now().isoformat()

    def _save_to_storage(self, event: NewsEvent):
        """
        保存事件到存储

        Args:
            event: 新闻事件
        """
        # 保存到 Hive/PostgreSQL（通过 StorageService）
        if hasattr(self, 'storage_service') and self.storage_service:
            try:
                from hive_analysis.storage_service import ClassificationRecord
                record = ClassificationRecord(
                    content=event.content,
                    actual_label=event.actual_label,
                    predicted_label=event.predicted_label,
                    confidence=event.confidence,
                    is_correct=event.is_correct,
                    process_time_ms=event.process_time_ms,
                    created_at=datetime.now()
                )
                self.storage_service.save_record(record)
            except Exception as e:
                print(f"⚠ 存储服务保存失败: {e}")

        # 保存到 HBase
        if hasattr(self, 'hbase_store') and self.hbase_store:
            try:
                hbase_data = {
                    'event_id': event.id,
                    'content': event.content,
                    'actual_label': event.actual_label,
                    'predicted_label': event.predicted_label,
                    'confidence': event.confidence,
                    'is_correct': event.is_correct,
                    'timestamp': event.timestamp,
                    'process_time_ms': event.process_time_ms,
                    'batch_id': self._batch_id
                }
                self.hbase_store.put_classification_result(hbase_data)
            except Exception as e:
                print(f"⚠ HBase 保存失败: {e}")

    def get_stats(self) -> Dict:
        """获取当前统计数据"""
        with self._lock:
            return {
                'total_processed': self.stats.total_processed,
                'correct_count': self.stats.correct_count,
                'accuracy': self.stats.accuracy,
                'category_counts': dict(self.stats.category_counts),
                'category_correct': dict(self.stats.category_correct),
                'recent_events': list(self.stats.recent_events),
                'processing_rate': self.stats.processing_rate,
                'start_time': self.stats.start_time,
                'last_update': self.stats.last_update
            }

    def reset_stats(self):
        """重置统计数据"""
        with self._lock:
            self.stats = RealtimeStats()
            self._event_count = 0
            self._start_time = None

    async def start_stream(self, data_source: str = 'test', interval: float = 0.3,
                           max_events: int = None, shuffle: bool = True,
                           save_to_db: bool = False):
        """
        启动实时数据流

        Args:
            data_source: 数据源 ('train', 'test', 'val')
            interval: 事件间隔(秒)
            max_events: 最大事件数
            shuffle: 是否随机打乱
            save_to_db: 是否保存到数据库
        """
        # ✅ 修复：只检查文件存在性，不统计行数（避免卡顿）
        # 如果数据文件不存在，才进行划分
        if not os.path.exists(self.data_loader.train_file) or \
           not os.path.exists(self.data_loader.val_file) or \
           not os.path.exists(self.data_loader.test_file):
            print("数据集未准备，正在划分...")
            self.data_loader.split_dataset()

        # 生成批次ID
        self._batch_id = f"batch_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

        # 加载数据 (使用load_file_raw获取字符串格式)
        if data_source == 'train':
            data = self.data_loader.load_file_raw(self.data_loader.train_file)
        elif data_source == 'val':
            data = self.data_loader.load_file_raw(self.data_loader.val_file)
        else:
            data = self.data_loader.load_file_raw(self.data_loader.test_file)

        if not data:
            print(f"数据加载失败: {data_source}")
            return

        if shuffle:
            random.shuffle(data)

        # 加载分类器
        if self.classifier is None:
            self.load_classifier()

        # 开始处理
        self.is_running = True
        self._start_time = time.time()
        self.stats.start_time = datetime.now().isoformat()

        print(f"开始实时流处理 - 数据源: {data_source}, 共 {len(data)} 条")

        count = 0
        for label, content in data:
            if not self.is_running:
                break

            if max_events and count >= max_events:
                break

            # 处理事件
            event = self.process_single(content, label)

            # 保存到存储（如果启用）
            if self.enable_storage:
                self._save_to_storage(event)

            # 通知回调
            self._notify_callbacks(event)

            count += 1
            # 每500条打印一次进度
            if count % 500 == 0:
                print(f"已处理 {count} 条, 准确率: {self.stats.accuracy}%")

            # 等待间隔
            await asyncio.sleep(interval)

        self.is_running = False
        print(f"流处理结束 - 共 {count} 条, 准确率: {self.stats.accuracy}%")

    def stop_stream(self):
        """停止数据流"""
        self.is_running = False

    def close(self):
        """关闭处理器，释放资源"""
        self.stop_stream()
        if self.storage_service:
            self.storage_service.close()


# 全局处理器实例
stream_processor = RealtimeStreamProcessor(enable_storage=False)


def get_stream_processor() -> RealtimeStreamProcessor:
    """获取流处理器实例"""
    return stream_processor


if __name__ == '__main__':
    # 测试流处理
    async def main():
        processor = RealtimeStreamProcessor()

        # 添加回调打印事件
        def print_event(event, stats):
            status = 'OK' if event['correct'] else 'WRONG'
            print(f"[{event['id']}] {event['actual']} -> {event['predicted']} "
                  f"({status}) 准确率: {stats['accuracy']}%")

        processor.add_callback(print_event)

        # 开始处理(测试20条)
        await processor.start_stream(data_source='test', interval=0.2, max_events=20)

    asyncio.run(main())
