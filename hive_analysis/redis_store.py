# -*- coding: utf-8 -*-
"""
Redis存储服务 - 管理实时新闻分类数据

数据结构:
- news:recent (List): 最近处理的新闻列表
- news:current (String): 当前正在处理的新闻
- news:stats:total (String): 总处理数
- news:stats:correct (String): 正确数
- news:stats:category (Hash): 各类别统计
- news:stats:updated (String): 最后更新时间
"""
import os
import sys
import json
from datetime import datetime
from typing import Dict, List, Optional
from dataclasses import dataclass

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.db_config import DBConfig
from config.model_config import ModelConfig


class RedisNewsStore:
    """
    Redis新闻数据存储

    用于:
    1. 存储实时分类结果
    2. 维护实时统计数据
    3. 提供给API读取最新数据
    """

    # Redis Key定义
    KEY_RECENT_NEWS = 'news:recent'           # 最近的新闻列表
    KEY_CURRENT_NEWS = 'news:current'         # 当前新闻
    KEY_STATS_TOTAL = 'news:stats:total'      # 总处理数
    KEY_STATS_CORRECT = 'news:stats:correct'  # 正确数
    KEY_STATS_CATEGORY = 'news:stats:category'  # 类别统计
    KEY_STATS_CATEGORY_CORRECT = 'news:stats:category_correct'  # 类别正确数
    KEY_STATS_UPDATED = 'news:stats:updated'  # 最后更新时间
    KEY_STREAM_STATUS = 'news:stream:status'  # 流处理状态

    def __init__(self):
        self.redis = None
        self._connected = False

    def connect(self) -> bool:
        """连接Redis"""
        try:
            import redis
            self.redis = redis.Redis(
                host=DBConfig.REDIS_HOST,
                port=DBConfig.REDIS_PORT,
                db=DBConfig.REDIS_DB,
                password=DBConfig.REDIS_PASSWORD,
                decode_responses=True,
                socket_connect_timeout=5
            )
            self.redis.ping()
            self._connected = True
            print(f"Redis连接成功: {DBConfig.REDIS_HOST}:{DBConfig.REDIS_PORT}")
            return True
        except ImportError:
            print("需要安装redis: pip install redis")
            return False
        except Exception as e:
            print(f"Redis连接失败: {e}")
            return False

    def _ensure_connected(self):
        """确保已连接"""
        if not self._connected:
            self.connect()

    # ==================== 写入操作 ====================

    def save_news_event(self, event: dict):
        """
        保存新闻分类事件

        Args:
            event: 分类事件字典，包含:
                - event_id, content, actual_label, predicted_label
                - confidence, is_correct, timestamp
        """
        self._ensure_connected()
        if not self.redis:
            return

        try:
            event_json = json.dumps(event, ensure_ascii=False)

            # 1. 添加到最近列表
            self.redis.lpush(self.KEY_RECENT_NEWS, event_json)
            self.redis.ltrim(self.KEY_RECENT_NEWS, 0, 99)  # 保留100条

            # 2. 设置当前新闻
            self.redis.set(self.KEY_CURRENT_NEWS, event_json)

            # 3. 更新统计
            self.redis.incr(self.KEY_STATS_TOTAL)
            if event.get('is_correct'):
                self.redis.incr(self.KEY_STATS_CORRECT)

            # 4. 更新类别统计
            predicted = event.get('predicted_label', 'unknown')
            actual = event.get('actual_label', 'unknown')
            self.redis.hincrby(self.KEY_STATS_CATEGORY, predicted, 1)
            if event.get('is_correct'):
                self.redis.hincrby(self.KEY_STATS_CATEGORY_CORRECT, actual, 1)

            # 5. 更新时间
            self.redis.set(self.KEY_STATS_UPDATED, datetime.now().isoformat())

        except Exception as e:
            print(f"Redis保存失败: {e}")

    def set_stream_status(self, status: str, info: dict = None):
        """设置流处理状态"""
        self._ensure_connected()
        if not self.redis:
            return

        data = {
            'status': status,  # 'running', 'stopped', 'paused'
            'updated_at': datetime.now().isoformat(),
            **(info or {})
        }
        self.redis.set(self.KEY_STREAM_STATUS, json.dumps(data, ensure_ascii=False))

    def reset_stats(self):
        """重置统计数据"""
        self._ensure_connected()
        if not self.redis:
            return

        keys = [
            self.KEY_RECENT_NEWS,
            self.KEY_CURRENT_NEWS,
            self.KEY_STATS_TOTAL,
            self.KEY_STATS_CORRECT,
            self.KEY_STATS_CATEGORY,
            self.KEY_STATS_CATEGORY_CORRECT,
            self.KEY_STATS_UPDATED
        ]
        self.redis.delete(*keys)
        print("Redis统计数据已重置")

    # ==================== 读取操作 ====================

    def get_recent_news(self, limit: int = 20) -> List[dict]:
        """获取最近的新闻列表"""
        self._ensure_connected()
        if not self.redis:
            return []

        try:
            items = self.redis.lrange(self.KEY_RECENT_NEWS, 0, limit - 1)
            return [json.loads(item) for item in items]
        except Exception as e:
            print(f"获取失败: {e}")
            return []

    def get_current_news(self) -> Optional[dict]:
        """获取当前新闻"""
        self._ensure_connected()
        if not self.redis:
            return None

        try:
            data = self.redis.get(self.KEY_CURRENT_NEWS)
            return json.loads(data) if data else None
        except:
            return None

    def get_stats(self) -> dict:
        """获取实时统计数据"""
        self._ensure_connected()
        if not self.redis:
            return self._empty_stats()

        try:
            total = int(self.redis.get(self.KEY_STATS_TOTAL) or 0)
            correct = int(self.redis.get(self.KEY_STATS_CORRECT) or 0)
            category_counts = self.redis.hgetall(self.KEY_STATS_CATEGORY) or {}
            category_correct = self.redis.hgetall(self.KEY_STATS_CATEGORY_CORRECT) or {}
            updated = self.redis.get(self.KEY_STATS_UPDATED)

            # 转换类别统计为int
            category_counts = {k: int(v) for k, v in category_counts.items()}
            category_correct = {k: int(v) for k, v in category_correct.items()}

            # 补全所有类别
            for cat in ModelConfig.CATEGORIES:
                if cat not in category_counts:
                    category_counts[cat] = 0
                if cat not in category_correct:
                    category_correct[cat] = 0

            accuracy = (correct / total * 100) if total > 0 else 0

            return {
                'total_processed': total,
                'correct_count': correct,
                'accuracy': round(accuracy, 2),
                'category_counts': category_counts,
                'category_correct': category_correct,
                'last_update': updated
            }

        except Exception as e:
            print(f"获取统计失败: {e}")
            return self._empty_stats()

    def get_stream_status(self) -> dict:
        """获取流处理状态"""
        self._ensure_connected()
        if not self.redis:
            return {'status': 'unknown'}

        try:
            data = self.redis.get(self.KEY_STREAM_STATUS)
            return json.loads(data) if data else {'status': 'stopped'}
        except:
            return {'status': 'unknown'}

    def get_category_accuracy(self) -> Dict[str, dict]:
        """获取各类别准确率"""
        stats = self.get_stats()
        result = {}

        for cat in ModelConfig.CATEGORIES:
            total = stats['category_counts'].get(cat, 0)
            correct = stats['category_correct'].get(cat, 0)
            accuracy = (correct / total * 100) if total > 0 else 0

            result[cat] = {
                'total': total,
                'correct': correct,
                'accuracy': round(accuracy, 2)
            }

        return result

    def _empty_stats(self) -> dict:
        """返回空统计"""
        return {
            'total_processed': 0,
            'correct_count': 0,
            'accuracy': 0,
            'category_counts': {cat: 0 for cat in ModelConfig.CATEGORIES},
            'category_correct': {cat: 0 for cat in ModelConfig.CATEGORIES},
            'last_update': None
        }

    def close(self):
        """关闭连接"""
        if self.redis:
            self.redis.close()
            self._connected = False
            print("Redis连接已关闭")


# 全局实例
_redis_store: Optional[RedisNewsStore] = None


def get_redis_store() -> RedisNewsStore:
    """获取Redis存储实例"""
    global _redis_store
    if _redis_store is None:
        _redis_store = RedisNewsStore()
        _redis_store.connect()
    return _redis_store


if __name__ == '__main__':
    # 测试
    store = RedisNewsStore()
    if store.connect():
        # 重置
        store.reset_stats()

        # 模拟保存
        for i in range(10):
            event = {
                'event_id': f'test-{i}',
                'content': f'测试新闻内容 {i}',
                'actual_label': '科技',
                'predicted_label': '科技' if i % 2 == 0 else '财经',
                'confidence': 0.9,
                'is_correct': i % 2 == 0,
                'timestamp': datetime.now().isoformat()
            }
            store.save_news_event(event)

        # 读取统计
        stats = store.get_stats()
        print(f"\n统计数据: {json.dumps(stats, ensure_ascii=False, indent=2)}")

        # 读取最近新闻
        recent = store.get_recent_news(5)
        print(f"\n最近5条: {len(recent)} 条")

        store.close()
