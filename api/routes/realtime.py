# -*- coding: utf-8 -*-
"""
实时数据API路由

数据流:
1. 前端 → 启动流处理 → Kafka Producer + Flink Processor
2. Flink处理结果 → Redis
3. API从Redis读取 → WebSocket推送到前端

支持两种模式:
- 完整模式: Kafka → Flink → Redis → API
- 简化模式: 直接处理(不需要Kafka/Redis)
"""
import os
import sys
import asyncio
import json
import threading
from datetime import datetime
from typing import List
from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Query, BackgroundTasks

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from config.model_config import ModelConfig

router = APIRouter()


# ==================== WebSocket连接管理 ====================

class ConnectionManager:
    """WebSocket连接管理器"""

    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        """广播消息"""
        if not self.active_connections:
            return

        message_str = json.dumps(message, ensure_ascii=False)
        disconnected = []

        for conn in self.active_connections:
            try:
                await conn.send_text(message_str)
            except:
                disconnected.append(conn)

        for conn in disconnected:
            self.disconnect(conn)

    def has_connections(self) -> bool:
        return len(self.active_connections) > 0


manager = ConnectionManager()

# 流处理状态
stream_status = {
    'mode': None,  # 'kafka' 或 'simple'
    'is_running': False,
    'producer_running': False,
    'processor_running': False
}


# ==================== 辅助函数 ====================

def get_redis_store():
    """获取Redis存储(懒加载)"""
    try:
        from hive_analysis.redis_store import get_redis_store as _get_store
        return _get_store()
    except:
        return None


def get_simple_processor():
    """获取简化版处理器(不需要Kafka)"""
    from flink_jobs.realtime_stream import get_stream_processor
    return get_stream_processor()


# ==================== API接口 ====================

@router.get("/stats", summary="获取实时统计数据")
async def get_realtime_stats():
    """
    获取实时统计数据
    优先从Redis读取，如果Redis不可用则从内存读取
    """
    # 尝试从Redis读取
    redis_store = get_redis_store()
    if redis_store and redis_store._connected:
        stats = redis_store.get_stats()
        source = 'redis'
    else:
        # 从简化处理器读取
        processor = get_simple_processor()
        stats = processor.get_stats()
        source = 'memory'

    return {
        "code": 0,
        "data": {
            "source": source,
            "timestamp": datetime.now().isoformat(),
            **stats,
            "stream_status": stream_status
        }
    }


@router.get("/recent-news", summary="获取最近处理的新闻")
async def get_recent_news(limit: int = Query(default=20, ge=1, le=100)):
    """获取最近处理的新闻列表"""
    redis_store = get_redis_store()
    if redis_store and redis_store._connected:
        news = redis_store.get_recent_news(limit)
    else:
        processor = get_simple_processor()
        stats = processor.get_stats()
        news = stats.get('recent_events', [])[:limit]

    return {"code": 0, "data": news}


@router.get("/current-news", summary="获取当前新闻")
async def get_current_news():
    """获取当前正在处理的新闻"""
    redis_store = get_redis_store()
    if redis_store and redis_store._connected:
        news = redis_store.get_current_news()
    else:
        processor = get_simple_processor()
        stats = processor.get_stats()
        recent = stats.get('recent_events', [])
        news = recent[0] if recent else None

    return {"code": 0, "data": news}


@router.get("/category-accuracy", summary="获取各类别准确率")
async def get_category_accuracy():
    """获取各类别分类准确率"""
    redis_store = get_redis_store()
    if redis_store and redis_store._connected:
        accuracy = redis_store.get_category_accuracy()
    else:
        processor = get_simple_processor()
        stats = processor.get_stats()
        accuracy = {}
        for cat in ModelConfig.CATEGORIES:
            total = stats['category_counts'].get(cat, 0)
            correct = stats.get('category_correct', {}).get(cat, 0)
            acc = (correct / total * 100) if total > 0 else 0
            accuracy[cat] = {'total': total, 'correct': correct, 'accuracy': round(acc, 2)}

    return {"code": 0, "data": accuracy}


@router.get("/stream-status", summary="获取流处理状态")
async def get_stream_status():
    """获取流处理状态"""
    return {
        "code": 0,
        "data": {
            **stream_status,
            "websocket_connections": len(manager.active_connections)
        }
    }


# ==================== Kafka模式控制 ====================

@router.post("/start-kafka-stream", summary="启动Kafka流处理(完整模式)")
async def start_kafka_stream(
    background_tasks: BackgroundTasks,
    source: str = Query(default="test", description="数据源"),
    interval: float = Query(default=0.5, ge=0.1, le=5.0),
    max_events: int = Query(default=None),
    enable_hbase: bool = Query(default=None, description="启用HBase存储"),
    enable_hive: bool = Query(default=None, description="启用Hive存储")
):
    """
    启动完整的Kafka流处理

    流程: Mock数据 → Kafka Producer → Kafka → Flink Processor → Redis → WebSocket

    存储行为:
    - 如果未指定存储参数，根据启动 profile 自动决定:
      * dev: 不启用存储
      * demo: 启用 HBase
      * production: 启用 HBase + Hive
      * light: 启用 HBase + Hive (采样)
    - 如果指定了存储参数，则使用指定的配置
    """
    global stream_status

    if stream_status['is_running']:
        return {"code": 1, "message": "流处理已在运行中"}

    # 根据启动 profile 决定默认存储配置
    storage_profile = os.environ.get('STORAGE_PROFILE', '')

    # 如果参数为 None（未指定），则根据 profile 自动配置
    if enable_hbase is None and enable_hive is None:
        if storage_profile == 'demo':
            enable_hbase = True
            enable_hive = False
            print(f"📋 Kafka模式 - 使用 demo 配置：HBase=启用, Hive=禁用")
        elif storage_profile == 'production':
            enable_hbase = True
            enable_hive = True
            print(f"📋 Kafka模式 - 使用 production 配置：HBase=启用, Hive=启用")
        elif storage_profile == 'light':
            enable_hbase = True
            enable_hive = True
            print(f"📋 Kafka模式 - 使用 light 配置：HBase=启用, Hive=启用(采样)")
        else:
            enable_hbase = False
            enable_hive = False
            print(f"📋 Kafka模式 - 使用 dev 配置：不启用存储")
    else:
        # 使用显式指定的参数
        enable_hbase = enable_hbase or False
        enable_hive = enable_hive or False
        print(f"📋 Kafka模式 - 使用自定义配置：HBase={enable_hbase}, Hive={enable_hive}")

    stream_status['mode'] = 'kafka'
    stream_status['is_running'] = True

    # 重置Redis统计
    redis_store = get_redis_store()
    if redis_store:
        redis_store.reset_stats()
        redis_store.set_stream_status('running', {'source': source})

    # 启动Kafka Producer(后台线程)
    def run_producer():
        global stream_status
        try:
            from kafka_module.producer import NewsKafkaProducer
            producer = NewsKafkaProducer()
            stream_status['producer_running'] = True
            producer.start_producing(
                mode='real',
                source=source,
                interval=interval,
                max_events=max_events
            )
        except Exception as e:
            print(f"Producer错误: {e}")
        finally:
            stream_status['producer_running'] = False

    # 启动Flink Processor(后台线程)
    def run_processor():
        global stream_status
        try:
            from flink_jobs.flink_processor import FlinkNewsProcessor

            # 根据参数决定是否启用 HBase 和 Hive
            enable_storage = enable_hbase or enable_hive
            processor = FlinkNewsProcessor(enable_redis=True, enable_hive=enable_storage)

            # 如果启用了 HBase，额外初始化 HBase 存储
            if enable_hbase:
                try:
                    from hive_analysis.hbase_store import HBaseStore
                    processor.hbase_store = HBaseStore()
                    print("✓ HBase 存储已启用")
                except Exception as e:
                    print(f"⚠ HBase 初始化失败: {e}")

            # 添加WebSocket回调
            def ws_callback(event, stats):
                if manager.has_connections():
                    asyncio.run(manager.broadcast({
                        "type": "news_event",
                        "event": event,
                        "stats": stats
                    }))

            processor.add_callback(ws_callback)
            stream_status['processor_running'] = True
            processor.start()
        except Exception as e:
            print(f"Processor错误: {e}")
        finally:
            stream_status['processor_running'] = False
            stream_status['is_running'] = False

    # 启动后台任务
    producer_thread = threading.Thread(target=run_producer, daemon=True)
    processor_thread = threading.Thread(target=run_processor, daemon=True)

    producer_thread.start()
    processor_thread.start()

    # 构建返回消息
    storage_info = []
    if enable_hbase:
        storage_info.append("HBase")
    if enable_hive:
        storage_info.append("Hive")

    if storage_info:
        storage_msg = f"，存储: {' + '.join(storage_info)}"
    else:
        storage_msg = "（不保存数据）"

    return {
        "code": 0,
        "message": f"Kafka流处理已启动，数据源: {source}，间隔: {interval}秒{storage_msg}"
    }


# ==================== 简化模式控制 ====================

@router.post("/start-stream", summary="启动流处理(简化模式)")
async def start_simple_stream(
    source: str = Query(default="test"),
    interval: float = Query(default=0.3, ge=0.1, le=5.0),
    max_events: int = Query(default=None),
    enable_storage: bool = Query(default=None, description="启用数据存储"),
    enable_hbase: bool = Query(default=None, description="启用HBase存储"),
    enable_hive: bool = Query(default=None, description="启用Hive存储")
):
    """
    启动简化版流处理(不需要Kafka)

    流程: 直接读取数据文件 → ML分类 → WebSocket推送

    存储行为:
    - 如果未指定存储参数，根据启动 profile 自动决定:
      * dev: 不启用存储
      * demo: 启用 HBase
      * production: 启用 HBase + Hive
      * light: 启用 HBase + Hive (采样)
    - 如果指定了存储参数，则使用指定的配置
    """
    global stream_status

    if stream_status['is_running']:
        return {"code": 1, "message": "流处理已在运行中"}

    processor = get_simple_processor()
    processor.reset_stats()

    # 根据启动 profile 决定默认存储配置
    storage_profile = os.environ.get('STORAGE_PROFILE', '')

    # 如果参数为 None（未指定），则根据 profile 自动配置
    if enable_storage is None and enable_hbase is None and enable_hive is None:
        if storage_profile == 'demo':
            # demo 模式：启用 HBase
            enable_hbase = True
            enable_hive = False
            print(f"📋 使用 demo 配置：HBase=启用, Hive=禁用")
        elif storage_profile == 'production':
            # production 模式：启用 HBase + Hive
            enable_hbase = True
            enable_hive = True
            print(f"📋 使用 production 配置：HBase=启用, Hive=启用")
        elif storage_profile == 'light':
            # light 模式：启用 HBase + Hive (采样)
            enable_hbase = True
            enable_hive = True
            print(f"📋 使用 light 配置：HBase=启用, Hive=启用(采样)")
        else:
            # dev 或其他：不启用存储
            enable_hbase = False
            enable_hive = False
            print(f"📋 使用 dev 配置：不启用存储")
    else:
        # 使用显式指定的参数
        enable_hbase = enable_hbase or False
        enable_hive = enable_hive or False
        enable_storage = enable_storage or False
        print(f"📋 使用自定义配置：HBase={enable_hbase}, Hive={enable_hive}")

    # 根据参数启用存储
    if enable_storage or enable_hbase or enable_hive:
        processor.enable_storage = True

        # 初始化存储服务
        try:
            from hive_analysis.storage_service import StorageService
            from hive_analysis.hbase_store import HBaseStore

            # 根据参数决定启用哪些存储
            use_hive = enable_hive or enable_storage
            processor.storage_service = StorageService(use_postgres=False, use_hive=use_hive)
            processor.storage_service.init()

            # 如果启用 HBase
            if enable_hbase or enable_storage:
                processor.hbase_store = HBaseStore()
                print("✓ HBase 存储已启用")

            print(f"✓ 存储服务已启用 (Hive: {use_hive}, HBase: {enable_hbase or enable_storage})")

        except Exception as e:
            print(f"⚠ 存储初始化失败: {e}")

    stream_status['mode'] = 'simple'
    stream_status['is_running'] = True

    # 设置WebSocket回调
    async def broadcast_event(event, stats):
        await manager.broadcast({
            "type": "news_event",
            "event": event,
            "stats": {
                "total_processed": stats['total_processed'],
                "correct_count": stats['correct_count'],
                "accuracy": stats['accuracy'],
                "category_counts": stats['category_counts'],
                "category_correct": stats.get('category_correct', {}),
                "processing_rate": stats['processing_rate']
            }
        })

    # 获取当前事件循环
    loop = asyncio.get_event_loop()

    def sync_callback(event, stats):
        if manager.has_connections():
            try:
                loop.create_task(broadcast_event(event, stats))
            except RuntimeError:
                asyncio.run_coroutine_threadsafe(broadcast_event(event, stats), loop)

    processor.add_callback(sync_callback)

    # 后台运行
    async def run_stream():
        global stream_status
        try:
            await processor.start_stream(
                data_source=source,
                interval=interval,
                max_events=max_events
            )
        finally:
            stream_status['is_running'] = False
            processor.remove_callback(sync_callback)

    # 在后台启动流处理
    asyncio.create_task(run_stream())

    # 构建返回消息
    storage_info = []
    if enable_hbase:
        storage_info.append("HBase")
    if enable_hive:
        storage_info.append("Hive")

    if storage_info:
        storage_msg = f"，存储: {' + '.join(storage_info)}"
    else:
        storage_msg = "（不保存数据）"

    return {
        "code": 0,
        "message": f"简化模式流处理已启动，数据源: {source}，间隔: {interval}秒{storage_msg}"
    }


@router.post("/stop-stream", summary="停止流处理")
async def stop_stream():
    """停止流处理"""
    global stream_status

    # 停止简化模式处理器
    processor = get_simple_processor()
    processor.stop_stream()

    # 更新状态
    stream_status['is_running'] = False
    stream_status['producer_running'] = False
    stream_status['processor_running'] = False

    # 更新Redis状态
    redis_store = get_redis_store()
    if redis_store:
        redis_store.set_stream_status('stopped')

    return {"code": 0, "message": "流处理已停止"}


@router.post("/reset-stats", summary="重置统计数据")
async def reset_stats():
    """重置所有统计数据"""
    # 重置内存统计
    processor = get_simple_processor()
    processor.reset_stats()

    # 重置Redis统计
    redis_store = get_redis_store()
    if redis_store:
        redis_store.reset_stats()

    return {"code": 0, "message": "统计数据已重置"}


# ==================== WebSocket ====================

@router.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """
    WebSocket实时数据推送

    消息类型:
    - init: 初始状态
    - news_event: 新闻分类事件
    - stats_update: 统计更新
    - heartbeat: 心跳
    """
    await manager.connect(websocket)

    try:
        # 发送初始状态
        redis_store = get_redis_store()
        if redis_store and redis_store._connected:
            stats = redis_store.get_stats()
        else:
            processor = get_simple_processor()
            stats = processor.get_stats()

        await websocket.send_text(json.dumps({
            "type": "init",
            "data": {
                "categories": ModelConfig.CATEGORIES,
                "stats": stats,
                "stream_status": stream_status
            }
        }, ensure_ascii=False))

        # 保持连接
        while True:
            try:
                data = await asyncio.wait_for(
                    websocket.receive_text(),
                    timeout=30.0
                )

                msg = json.loads(data)
                if msg.get("action") == "get_stats":
                    if redis_store and redis_store._connected:
                        stats = redis_store.get_stats()
                    else:
                        processor = get_simple_processor()
                        stats = processor.get_stats()

                    await websocket.send_text(json.dumps({
                        "type": "stats_update",
                        "data": stats
                    }, ensure_ascii=False))

            except asyncio.TimeoutError:
                # 心跳
                await websocket.send_text(json.dumps({
                    "type": "heartbeat",
                    "timestamp": datetime.now().isoformat()
                }))

    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception:
        manager.disconnect(websocket)
