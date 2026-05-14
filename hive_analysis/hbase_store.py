# -*- coding: utf-8 -*-
"""
HBase 存储模块

实现分类结果的实时存储到 HBase，满足大数据课程要求：
- 设计合理的行键 (RowKey)
- 设计列族 (Column Family)
- 支持快速随机查询

表设计：
- 表名: news_classification
- 列族:
  - info: 基本信息 (event_id, timestamp, content)
  - result: 分类结果 (actual, predicted, confidence, correct)
  - stats: 统计信息 (process_time, batch_id)
- 行键设计: reverse_timestamp + event_id (支持按时间倒序查询最新数据)

依赖:
- happybase (HBase Python客户端)
- thrift
"""
import os
import sys
import time
import json
import hashlib
from datetime import datetime
from typing import Dict, List, Optional

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class HBaseConfig:
    """HBase 配置"""
    HOST = os.environ.get('HBASE_HOST', 'localhost')
    PORT = int(os.environ.get('HBASE_PORT', 9090))  # Thrift 端口
    TABLE_NAME = 'news_classification'

    # 列族定义
    COLUMN_FAMILIES = {
        'info': dict(),     # 基本信息
        'result': dict(),   # 分类结果
        'stats': dict()     # 统计信息
    }


class HBaseStore:
    """
    HBase 存储服务

    功能：
    1. 创建表和列族
    2. 写入分类结果
    3. 查询最新结果
    4. 按类别统计查询
    """

    def __init__(self, host: str = None, port: int = None):
        """
        初始化 HBase 连接

        Args:
            host: HBase Thrift 服务地址
            port: HBase Thrift 端口
        """
        self.host = host or HBaseConfig.HOST
        self.port = port or HBaseConfig.PORT
        self.table_name = HBaseConfig.TABLE_NAME
        self.connection = None
        self.table = None
        self._connected = False

        self._connect()

    def _connect(self):
        """连接 HBase"""
        try:
            import happybase

            self.connection = happybase.Connection(
                host=self.host,
                port=self.port,
                autoconnect=True
            )
            self._connected = True
            print(f"HBase 连接成功: {self.host}:{self.port}")

            # 确保表存在
            self._ensure_table()

        except ImportError:
            print("警告: happybase 未安装，请运行: pip install happybase")
            self._connected = False
        except Exception as e:
            print(f"HBase 连接失败: {e}")
            self._connected = False

    def _ensure_table(self):
        """确保表存在"""
        if not self._connected:
            return

        try:
            tables = self.connection.tables()
            table_name_bytes = self.table_name.encode('utf-8')

            if table_name_bytes not in tables:
                print(f"创建 HBase 表: {self.table_name}")
                self.connection.create_table(
                    self.table_name,
                    HBaseConfig.COLUMN_FAMILIES
                )
                print(f"表 {self.table_name} 创建成功")
            else:
                print(f"表 {self.table_name} 已存在")

            self.table = self.connection.table(self.table_name)

        except Exception as e:
            print(f"确保表存在失败: {e}")

    @staticmethod
    def generate_row_key(event_id: str, timestamp: datetime = None) -> str:
        """
        生成行键

        设计原则：
        1. 使用反转时间戳，确保最新数据在前面
        2. 添加事件ID，确保唯一性
        3. 添加哈希前缀，避免热点问题

        格式: hash_prefix + reverse_timestamp + event_id

        Args:
            event_id: 事件ID
            timestamp: 时间戳

        Returns:
            行键字符串
        """
        if timestamp is None:
            timestamp = datetime.now()

        # 反转时间戳 (9999999999 - 当前时间戳)
        reverse_ts = 9999999999 - int(timestamp.timestamp())

        # 哈希前缀 (取event_id的MD5前4位)
        hash_prefix = hashlib.md5(event_id.encode()).hexdigest()[:4]

        # 组合行键
        row_key = f"{hash_prefix}_{reverse_ts}_{event_id}"

        return row_key

    def put_classification_result(self, result: Dict) -> bool:
        """
        存储分类结果

        Args:
            result: 分类结果字典，包含：
                - event_id: 事件ID
                - content: 新闻内容
                - actual_label: 真实标签
                - predicted_label: 预测标签
                - confidence: 置信度
                - is_correct: 是否正确
                - timestamp: 时间戳

        Returns:
            是否成功
        """
        if not self._connected or self.table is None:
            return False

        try:
            event_id = result.get('event_id', str(time.time()))
            timestamp = datetime.fromisoformat(result.get('timestamp', datetime.now().isoformat()))

            # 生成行键
            row_key = self.generate_row_key(event_id, timestamp)

            # 构建数据（支持两种字段名格式）
            actual_label = result.get('actual_label') or result.get('actual', '')
            predicted_label = result.get('predicted_label') or result.get('predicted', '')
            is_correct = result.get('is_correct') if result.get('is_correct') is not None else result.get('correct', False)

            data = {
                # info 列族 - 基本信息
                b'info:event_id': str(event_id).encode(),
                b'info:timestamp': str(timestamp.isoformat()).encode(),
                b'info:content': str(result.get('content', ''))[:500].encode('utf-8'),

                # result 列族 - 分类结果
                b'result:actual': str(actual_label).encode('utf-8'),
                b'result:predicted': str(predicted_label).encode('utf-8'),
                b'result:confidence': str(result.get('confidence', 0)).encode(),
                b'result:correct': str(is_correct).encode(),

                # stats 列族 - 统计信息
                b'stats:process_time': str(result.get('process_time_ms', 0)).encode(),
                b'stats:batch_id': str(result.get('batch_id', '')).encode()
            }

            # 写入 HBase
            self.table.put(row_key.encode(), data)
            return True

        except Exception as e:
            print(f"HBase 写入失败: {e}")
            return False

    def put_batch(self, results: List[Dict]) -> int:
        """
        批量存储分类结果

        Args:
            results: 分类结果列表

        Returns:
            成功写入的数量
        """
        if not self._connected or self.table is None:
            return 0

        success_count = 0
        batch = self.table.batch()

        try:
            for result in results:
                event_id = result.get('event_id', str(time.time()))
                timestamp = datetime.fromisoformat(
                    result.get('timestamp', datetime.now().isoformat())
                )
                row_key = self.generate_row_key(event_id, timestamp)

                data = {
                    b'info:event_id': str(event_id).encode(),
                    b'info:timestamp': str(timestamp.isoformat()).encode(),
                    b'info:content': str(result.get('content', ''))[:500].encode('utf-8'),
                    b'result:actual': str(result.get('actual_label', '')).encode('utf-8'),
                    b'result:predicted': str(result.get('predicted_label', '')).encode('utf-8'),
                    b'result:confidence': str(result.get('confidence', 0)).encode(),
                    b'result:correct': str(result.get('is_correct', False)).encode(),
                    b'stats:process_time': str(result.get('process_time_ms', 0)).encode(),
                    b'stats:batch_id': str(result.get('batch_id', '')).encode()
                }

                batch.put(row_key.encode(), data)
                success_count += 1

            batch.send()
            return success_count

        except Exception as e:
            print(f"HBase 批量写入失败: {e}")
            return success_count

    def get_recent_results(self, limit: int = 20) -> List[Dict]:
        """
        获取最近的分类结果

        由于行键使用反转时间戳，scan 会自动返回最新的数据

        Args:
            limit: 返回数量限制

        Returns:
            分类结果列表
        """
        if not self._connected or self.table is None:
            return []

        results = []
        try:
            for key, data in self.table.scan(limit=limit):
                result = {
                    'row_key': key.decode(),
                    'event_id': data.get(b'info:event_id', b'').decode(),
                    'timestamp': data.get(b'info:timestamp', b'').decode(),
                    'content': data.get(b'info:content', b'').decode('utf-8'),
                    'actual_label': data.get(b'result:actual', b'').decode('utf-8'),
                    'predicted_label': data.get(b'result:predicted', b'').decode('utf-8'),
                    'confidence': float(data.get(b'result:confidence', b'0').decode()),
                    'is_correct': data.get(b'result:correct', b'False').decode() == 'True'
                }
                results.append(result)

        except Exception as e:
            print(f"HBase 查询失败: {e}")

        return results

    def get_by_event_id(self, event_id: str) -> Optional[Dict]:
        """
        根据事件ID查询

        Args:
            event_id: 事件ID

        Returns:
            分类结果
        """
        if not self._connected or self.table is None:
            return None

        try:
            # 由于行键包含时间戳，需要扫描匹配
            prefix = hashlib.md5(event_id.encode()).hexdigest()[:4]

            for key, data in self.table.scan(row_prefix=prefix.encode(), limit=100):
                if event_id in key.decode():
                    return {
                        'row_key': key.decode(),
                        'event_id': data.get(b'info:event_id', b'').decode(),
                        'timestamp': data.get(b'info:timestamp', b'').decode(),
                        'content': data.get(b'info:content', b'').decode('utf-8'),
                        'actual_label': data.get(b'result:actual', b'').decode('utf-8'),
                        'predicted_label': data.get(b'result:predicted', b'').decode('utf-8'),
                        'confidence': float(data.get(b'result:confidence', b'0').decode()),
                        'is_correct': data.get(b'result:correct', b'False').decode() == 'True'
                    }

        except Exception as e:
            print(f"HBase 查询失败: {e}")

        return None

    def get_statistics(self) -> Dict:
        """
        获取统计数据

        Returns:
            统计信息
        """
        if not self._connected or self.table is None:
            return {}

        stats = {
            'total_count': 0,
            'correct_count': 0,
            'category_counts': {},
            'accuracy': 0.0
        }

        try:
            for key, data in self.table.scan(limit=10000):
                stats['total_count'] += 1

                is_correct = data.get(b'result:correct', b'False').decode() == 'True'
                if is_correct:
                    stats['correct_count'] += 1

                predicted = data.get(b'result:predicted', b'').decode('utf-8')
                if predicted:
                    stats['category_counts'][predicted] = \
                        stats['category_counts'].get(predicted, 0) + 1

            if stats['total_count'] > 0:
                stats['accuracy'] = round(
                    stats['correct_count'] / stats['total_count'] * 100, 2
                )

        except Exception as e:
            print(f"HBase 统计失败: {e}")

        return stats

    def delete_table(self):
        """删除表"""
        if not self._connected:
            return

        try:
            self.connection.delete_table(self.table_name, disable=True)
            print(f"表 {self.table_name} 已删除")
        except Exception as e:
            print(f"删除表失败: {e}")

    def close(self):
        """关闭连接"""
        if self.connection:
            self.connection.close()
            self._connected = False
            print("HBase 连接已关闭")


# 全局实例
_hbase_store = None


def get_hbase_store() -> HBaseStore:
    """获取 HBase 存储实例"""
    global _hbase_store
    if _hbase_store is None:
        _hbase_store = HBaseStore()
    return _hbase_store


if __name__ == "__main__":
    # 测试
    store = HBaseStore()

    if store._connected:
        # 测试写入
        test_result = {
            'event_id': 'test-001',
            'content': '3750 648 900 3731 6109',
            'actual_label': '财经',
            'predicted_label': '财经',
            'confidence': 0.95,
            'is_correct': True,
            'timestamp': datetime.now().isoformat()
        }

        print("\n测试写入...")
        success = store.put_classification_result(test_result)
        print(f"写入结果: {'成功' if success else '失败'}")

        print("\n测试查询最近结果...")
        results = store.get_recent_results(5)
        for r in results:
            print(f"  {r['event_id']}: {r['predicted_label']}")

        print("\n测试统计...")
        stats = store.get_statistics()
        print(f"  总数: {stats.get('total_count', 0)}")
        print(f"  正确: {stats.get('correct_count', 0)}")
        print(f"  准确率: {stats.get('accuracy', 0)}%")

        store.close()
    else:
        print("HBase 未连接，跳过测试")
