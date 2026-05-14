# -*- coding: utf-8 -*-
"""
Mock数据生成器 - 模拟实时新闻数据流

适配天池新闻分类数据集:
- 从已划分的数据集中随机抽取
- 文本格式为空格分隔的数字ID序列
- 14个分类类别
"""
import os
import sys
import json
import random
import time
import uuid
from datetime import datetime
from typing import Generator, Dict, List, Optional
from dataclasses import dataclass, asdict

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.model_config import ModelConfig
from data_collection.data_loader import DataLoader


@dataclass
class MockNewsEvent:
    """模拟新闻事件"""
    event_id: str
    content: str  # 空格分隔的数字ID序列
    category: str  # 真实类别名称(用于验证)
    category_id: int  # 类别ID (0-13)
    timestamp: str
    source: str = "mock_generator"

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)


class MockDataGenerator:
    """
    Mock数据生成器

    从天池新闻分类数据集中随机抽取数据，模拟实时新闻流
    """

    def __init__(self):
        self.data_loader = DataLoader()
        self.categories = ModelConfig.CATEGORIES
        self.num_classes = ModelConfig.NUM_CLASSES
        self._cache = {}  # 缓存加载的数据
        self._initialized = False

    def initialize(self, force: bool = False):
        """初始化 - 确保数据集已划分"""
        if self._initialized and not force:
            return

        try:
            self.data_loader.split_dataset()
            self._initialized = True
            print("Mock数据生成器初始化完成")
        except Exception as e:
            print(f"初始化失败: {e}")
            raise

    def _load_data(self, source: str = 'test') -> List[tuple]:
        """加载数据到缓存"""
        if source not in self._cache:
            self.initialize()

            if source == 'train':
                data = self.data_loader.load_file_raw(self.data_loader.train_file)
            elif source == 'val':
                data = self.data_loader.load_file_raw(self.data_loader.val_file)
            elif source == 'test':
                data = self.data_loader.load_file_raw(self.data_loader.test_file)
            else:
                # 加载所有数据
                data = []
                for file_path in [self.data_loader.train_file,
                                   self.data_loader.val_file,
                                   self.data_loader.test_file]:
                    if os.path.exists(file_path):
                        data.extend(self.data_loader.load_file_raw(file_path))

            self._cache[source] = data
            print(f"已加载数据源 '{source}': {len(data)} 条")

        return self._cache.get(source, [])

    def generate_event(self, source: str = 'test') -> MockNewsEvent:
        """从真实数据中随机抽取生成事件"""
        data = self._load_data(source)
        if not data:
            raise ValueError(f"无法加载数据源: {source}")

        category_name, content = random.choice(data)

        # 获取类别ID
        category_id = ModelConfig.CATEGORY_TO_ID.get(category_name, -1)

        return MockNewsEvent(
            event_id=f"news-{uuid.uuid4().hex[:12]}",
            content=content,
            category=category_name,
            category_id=category_id,
            timestamp=datetime.now().isoformat(),
            source=f"tianchi_dataset:{source}"
        )

    def generate_by_category(self, category: str = None, source: str = 'test') -> MockNewsEvent:
        """生成指定类别的事件"""
        data = self._load_data(source)
        if not data:
            raise ValueError(f"无法加载数据源: {source}")

        if category is None:
            category = random.choice(self.categories)

        # 筛选指定类别的数据
        filtered_data = [(cat, content) for cat, content in data if cat == category]

        if not filtered_data:
            # 如果没有找到指定类别，随机选择
            category_name, content = random.choice(data)
        else:
            category_name, content = random.choice(filtered_data)

        category_id = ModelConfig.CATEGORY_TO_ID.get(category_name, -1)

        return MockNewsEvent(
            event_id=f"news-{uuid.uuid4().hex[:12]}",
            content=content,
            category=category_name,
            category_id=category_id,
            timestamp=datetime.now().isoformat(),
            source=f"tianchi_dataset:{source}"
        )

    def generate_stream(
        self,
        mode: str = 'real',
        source: str = 'test',
        interval: float = 0.5,
        max_events: int = None
    ) -> Generator[MockNewsEvent, None, None]:
        """
        生成新闻事件流

        Args:
            mode: 生成模式 (目前只支持'real')
            source: 数据源 ('train', 'test', 'val', 'all')
            interval: 事件间隔(秒)
            max_events: 最大事件数(None=无限)

        Yields:
            MockNewsEvent
        """
        self.initialize()
        count = 0

        while True:
            if max_events and count >= max_events:
                break

            try:
                event = self.generate_event(source)
                yield event
                count += 1

                if interval > 0:
                    time.sleep(interval)

            except Exception as e:
                print(f"生成事件失败: {e}")
                continue

    def generate_batch(self, count: int = 100, source: str = 'test') -> List[MockNewsEvent]:
        """批量生成事件"""
        events = []
        for event in self.generate_stream(source=source, interval=0, max_events=count):
            events.append(event)
        return events

    def get_category_distribution(self, source: str = 'test') -> Dict[str, int]:
        """获取数据源中各类别的分布"""
        data = self._load_data(source)
        distribution = {cat: 0 for cat in self.categories}
        for cat, _ in data:
            if cat in distribution:
                distribution[cat] += 1
        return distribution


class MockServer:
    """
    Mock Server - HTTP服务模式的数据生成器
    """

    def __init__(self, host: str = '0.0.0.0', port: int = 8001):
        self.host = host
        self.port = port
        self.generator = MockDataGenerator()

    def run(self):
        """启动Mock Server"""
        try:
            from fastapi import FastAPI, Query
            import uvicorn

            app = FastAPI(title="Mock News Data Server", version="2.0.0",
                          description="天池新闻分类数据模拟服务")

            @app.on_event("startup")
            async def startup():
                self.generator.initialize()

            @app.get("/news/single")
            async def get_single_news(
                source: str = Query(default="test", description="数据源: train/test/val/all"),
                category: str = Query(default=None, description="指定类别")
            ):
                """获取单条新闻"""
                if category:
                    event = self.generator.generate_by_category(category, source)
                else:
                    event = self.generator.generate_event(source)
                return event.to_dict()

            @app.get("/news/batch")
            async def get_batch_news(
                count: int = Query(default=10, ge=1, le=1000),
                source: str = Query(default="test")
            ):
                """批量获取新闻"""
                events = self.generator.generate_batch(count, source)
                return {"count": len(events), "events": [e.to_dict() for e in events]}

            @app.get("/categories")
            async def get_categories():
                """获取所有类别"""
                return {
                    "categories": ModelConfig.CATEGORIES,
                    "num_classes": ModelConfig.NUM_CLASSES,
                    "category_mapping": ModelConfig.CATEGORY_TO_ID
                }

            @app.get("/distribution")
            async def get_distribution(source: str = Query(default="test")):
                """获取类别分布"""
                dist = self.generator.get_category_distribution(source)
                return {"source": source, "distribution": dist}

            print(f"Mock Server启动: http://{self.host}:{self.port}")
            print(f"API文档: http://{self.host}:{self.port}/docs")
            uvicorn.run(app, host=self.host, port=self.port)

        except ImportError:
            print("需要安装fastapi和uvicorn: pip install fastapi uvicorn")


if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description='Mock数据生成器')
    parser.add_argument('--mode', choices=['stream', 'batch', 'server'], default='stream',
                        help='运行模式: stream(流式生成), batch(批量生成), server(HTTP服务)')
    parser.add_argument('--count', type=int, default=10, help='生成数量')
    parser.add_argument('--interval', type=float, default=0.5, help='事件间隔(秒)')
    parser.add_argument('--source', default='test', help='数据源: train/test/val/all')
    parser.add_argument('--port', type=int, default=8001, help='Mock Server端口')

    args = parser.parse_args()

    if args.mode == 'server':
        server = MockServer(port=args.port)
        server.run()
    elif args.mode == 'batch':
        generator = MockDataGenerator()
        events = generator.generate_batch(args.count, source=args.source)
        print(f"\n生成 {len(events)} 条新闻:")
        print("-" * 60)
        for event in events:
            print(f"[{event.category}] {event.content[:60]}...")
    else:  # stream
        generator = MockDataGenerator()
        print(f"开始生成新闻流 (间隔: {args.interval}秒)...")
        print("-" * 60)
        for event in generator.generate_stream(
            source=args.source,
            interval=args.interval,
            max_events=args.count
        ):
            print(f"[{event.category}] ID:{event.category_id} | {event.content[:50]}...")
