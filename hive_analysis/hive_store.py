# -*- coding: utf-8 -*-
"""
Hive 数据仓库模块

实现分类结果的离线存储到 Hive，满足大数据课程要求：
- 设计分区表（按日期分区）
- 支持批量写入
- 支持复杂查询和分析

表设计：
- 数据库: news_classification_db
- 表名: classification_results
- 分区: dt (日期分区，格式: YYYY-MM-DD)
- 格式: Parquet (列式存储，高压缩比)

依赖:
- pyhive
- thrift
- sasl (可选，用于Kerberos认证)
"""
import os
import sys
from datetime import datetime, date
from typing import Dict, List, Optional

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class HiveConfig:
    """Hive 配置"""
    HOST = os.environ.get('HIVE_HOST', 'localhost')
    PORT = int(os.environ.get('HIVE_PORT', 10000))
    DATABASE = 'news_classification_db'
    TABLE_NAME = 'classification_results'
    STATS_TABLE = 'daily_statistics'
    USERNAME = os.environ.get('HIVE_USER', 'hive')


class HiveStore:
    """
    Hive 数据仓库存储服务

    功能：
    1. 创建数据库和分区表
    2. 批量写入分类结果
    3. 复杂查询和统计分析
    4. 按日期分区管理
    """

    def __init__(self, host: str = None, port: int = None):
        """
        初始化 Hive 连接

        Args:
            host: Hive Server2 地址
            port: Hive Server2 端口
        """
        self.host = host or HiveConfig.HOST
        self.port = port or HiveConfig.PORT
        self.database = HiveConfig.DATABASE
        self.table_name = HiveConfig.TABLE_NAME
        self.stats_table = HiveConfig.STATS_TABLE
        self.connection = None
        self.cursor = None
        self._connected = False

        self._connect()

    def _connect(self):
        """连接 Hive"""
        try:
            from pyhive import hive

            self.connection = hive.Connection(
                host=self.host,
                port=self.port,
                username=HiveConfig.USERNAME,
                database='default'
            )
            self.cursor = self.connection.cursor()
            self._connected = True
            print(f"Hive 连接成功: {self.host}:{self.port}")

            # 确保数据库和表存在
            self._ensure_database()
            self._ensure_tables()

        except ImportError:
            print("警告: pyhive 未安装，请运行: pip install pyhive thrift")
            self._connected = False
        except Exception as e:
            print(f"Hive 连接失败: {e}")
            self._connected = False

    def _ensure_database(self):
        """确保数据库存在"""
        if not self._connected:
            return

        try:
            self.cursor.execute(f"CREATE DATABASE IF NOT EXISTS {self.database}")
            self.cursor.execute(f"USE {self.database}")
            print(f"使用数据库: {self.database}")
        except Exception as e:
            print(f"创建数据库失败: {e}")

    def _ensure_tables(self):
        """确保表存在"""
        if not self._connected:
            return

        try:
            # 1. 创建分类结果表（按日期分区）
            create_results_table = f"""
            CREATE TABLE IF NOT EXISTS {self.table_name} (
                event_id STRING COMMENT '事件ID',
                content STRING COMMENT '新闻内容',
                actual_label STRING COMMENT '真实标签',
                predicted_label STRING COMMENT '预测标签',
                confidence DOUBLE COMMENT '置信度',
                is_correct BOOLEAN COMMENT '是否正确',
                process_time_ms DOUBLE COMMENT '处理耗时(毫秒)',
                batch_id STRING COMMENT '批次ID',
                created_at TIMESTAMP COMMENT '创建时间'
            )
            PARTITIONED BY (dt STRING COMMENT '日期分区')
            STORED AS PARQUET
            TBLPROPERTIES ('parquet.compression'='SNAPPY')
            """
            self.cursor.execute(create_results_table)
            print(f"表 {self.table_name} 已就绪")

            # 2. 创建每日统计表
            create_stats_table = f"""
            CREATE TABLE IF NOT EXISTS {self.stats_table} (
                stat_date STRING COMMENT '统计日期',
                category STRING COMMENT '类别',
                total_count BIGINT COMMENT '总数',
                correct_count BIGINT COMMENT '正确数',
                accuracy DOUBLE COMMENT '准确率',
                avg_confidence DOUBLE COMMENT '平均置信度',
                avg_process_time DOUBLE COMMENT '平均处理时间'
            )
            PARTITIONED BY (dt STRING COMMENT '日期分区')
            STORED AS PARQUET
            """
            self.cursor.execute(create_stats_table)
            print(f"表 {self.stats_table} 已就绪")

        except Exception as e:
            print(f"创建表失败: {e}")

    def insert_result(self, result: Dict) -> bool:
        """
        插入单条分类结果

        Args:
            result: 分类结果字典

        Returns:
            是否成功
        """
        if not self._connected:
            return False

        try:
            # 获取分区日期
            timestamp = result.get('timestamp', datetime.now().isoformat())
            if isinstance(timestamp, str):
                dt = timestamp[:10]  # YYYY-MM-DD
            else:
                dt = timestamp.strftime('%Y-%m-%d')

            # 构建插入语句
            insert_sql = f"""
            INSERT INTO {self.table_name} PARTITION (dt='{dt}')
            VALUES (
                '{result.get('event_id', '')}',
                '{str(result.get('content', ''))[:500].replace("'", "''")}',
                '{result.get('actual_label', '')}',
                '{result.get('predicted_label', '')}',
                {result.get('confidence', 0)},
                {str(result.get('is_correct', False)).lower()},
                {result.get('process_time_ms', 0)},
                '{result.get('batch_id', '')}',
                '{timestamp}'
            )
            """
            self.cursor.execute(insert_sql)
            return True

        except Exception as e:
            print(f"Hive 插入失败: {e}")
            return False

    def insert_batch(self, results: List[Dict]) -> int:
        """
        批量插入分类结果

        Args:
            results: 分类结果列表

        Returns:
            成功插入的数量
        """
        if not self._connected or not results:
            return 0

        success_count = 0

        # 按日期分组
        by_date = {}
        for result in results:
            timestamp = result.get('timestamp', datetime.now().isoformat())
            if isinstance(timestamp, str):
                dt = timestamp[:10]
            else:
                dt = timestamp.strftime('%Y-%m-%d')

            if dt not in by_date:
                by_date[dt] = []
            by_date[dt].append(result)

        # 按分区批量插入
        for dt, date_results in by_date.items():
            try:
                values = []
                for r in date_results:
                    timestamp = r.get('timestamp', datetime.now().isoformat())
                    content = str(r.get('content', ''))[:500].replace("'", "''")
                    value = f"""(
                        '{r.get('event_id', '')}',
                        '{content}',
                        '{r.get('actual_label', '')}',
                        '{r.get('predicted_label', '')}',
                        {r.get('confidence', 0)},
                        {str(r.get('is_correct', False)).lower()},
                        {r.get('process_time_ms', 0)},
                        '{r.get('batch_id', '')}',
                        '{timestamp}'
                    )"""
                    values.append(value)

                insert_sql = f"""
                INSERT INTO {self.table_name} PARTITION (dt='{dt}')
                VALUES {', '.join(values)}
                """
                self.cursor.execute(insert_sql)
                success_count += len(date_results)

            except Exception as e:
                print(f"Hive 批量插入失败 (日期 {dt}): {e}")

        return success_count

    def query_by_date(self, date_str: str, limit: int = 100) -> List[Dict]:
        """
        按日期查询分类结果

        Args:
            date_str: 日期字符串 (YYYY-MM-DD)
            limit: 返回数量限制

        Returns:
            分类结果列表
        """
        if not self._connected:
            return []

        try:
            query = f"""
            SELECT event_id, content, actual_label, predicted_label,
                   confidence, is_correct, process_time_ms, created_at
            FROM {self.table_name}
            WHERE dt = '{date_str}'
            LIMIT {limit}
            """
            self.cursor.execute(query)
            columns = ['event_id', 'content', 'actual_label', 'predicted_label',
                       'confidence', 'is_correct', 'process_time_ms', 'created_at']

            results = []
            for row in self.cursor.fetchall():
                result = dict(zip(columns, row))
                results.append(result)

            return results

        except Exception as e:
            print(f"Hive 查询失败: {e}")
            return []

    def get_daily_statistics(self, date_str: str = None) -> Dict:
        """
        获取每日统计数据

        Args:
            date_str: 日期字符串，默认今天

        Returns:
            统计信息
        """
        if not self._connected:
            return {}

        if date_str is None:
            date_str = date.today().strftime('%Y-%m-%d')

        try:
            query = f"""
            SELECT
                COUNT(*) as total_count,
                SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) as correct_count,
                AVG(confidence) as avg_confidence,
                AVG(process_time_ms) as avg_process_time
            FROM {self.table_name}
            WHERE dt = '{date_str}'
            """
            self.cursor.execute(query)
            row = self.cursor.fetchone()

            if row:
                total = row[0] or 0
                correct = row[1] or 0
                return {
                    'date': date_str,
                    'total_count': total,
                    'correct_count': correct,
                    'accuracy': round(correct / total * 100, 2) if total > 0 else 0,
                    'avg_confidence': round(row[2] or 0, 4),
                    'avg_process_time': round(row[3] or 0, 2)
                }

        except Exception as e:
            print(f"Hive 统计查询失败: {e}")

        return {}

    def get_category_statistics(self, date_str: str = None) -> List[Dict]:
        """
        获取各类别统计

        Args:
            date_str: 日期字符串

        Returns:
            各类别统计列表
        """
        if not self._connected:
            return []

        if date_str is None:
            date_str = date.today().strftime('%Y-%m-%d')

        try:
            query = f"""
            SELECT
                actual_label,
                COUNT(*) as total_count,
                SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) as correct_count,
                AVG(confidence) as avg_confidence
            FROM {self.table_name}
            WHERE dt = '{date_str}'
            GROUP BY actual_label
            ORDER BY total_count DESC
            """
            self.cursor.execute(query)

            results = []
            for row in self.cursor.fetchall():
                total = row[1] or 0
                correct = row[2] or 0
                results.append({
                    'category': row[0],
                    'total_count': total,
                    'correct_count': correct,
                    'accuracy': round(correct / total * 100, 2) if total > 0 else 0,
                    'avg_confidence': round(row[3] or 0, 4)
                })

            return results

        except Exception as e:
            print(f"Hive 类别统计查询失败: {e}")
            return []

    def get_confusion_matrix(self, date_str: str = None) -> Dict:
        """
        获取混淆矩阵

        Args:
            date_str: 日期字符串

        Returns:
            混淆矩阵数据
        """
        if not self._connected:
            return {}

        if date_str is None:
            date_str = date.today().strftime('%Y-%m-%d')

        try:
            query = f"""
            SELECT
                actual_label,
                predicted_label,
                COUNT(*) as count
            FROM {self.table_name}
            WHERE dt = '{date_str}'
            GROUP BY actual_label, predicted_label
            """
            self.cursor.execute(query)

            matrix = {}
            for row in self.cursor.fetchall():
                actual = row[0]
                predicted = row[1]
                count = row[2]

                if actual not in matrix:
                    matrix[actual] = {}
                matrix[actual][predicted] = count

            return matrix

        except Exception as e:
            print(f"Hive 混淆矩阵查询失败: {e}")
            return {}

    def compute_and_save_daily_stats(self, date_str: str = None):
        """
        计算并保存每日统计到统计表

        Args:
            date_str: 日期字符串
        """
        if not self._connected:
            return

        if date_str is None:
            date_str = date.today().strftime('%Y-%m-%d')

        try:
            # 计算各类别统计
            query = f"""
            INSERT OVERWRITE TABLE {self.stats_table} PARTITION (dt='{date_str}')
            SELECT
                '{date_str}' as stat_date,
                actual_label as category,
                COUNT(*) as total_count,
                SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) as correct_count,
                AVG(CASE WHEN is_correct THEN 1.0 ELSE 0.0 END) * 100 as accuracy,
                AVG(confidence) as avg_confidence,
                AVG(process_time_ms) as avg_process_time
            FROM {self.table_name}
            WHERE dt = '{date_str}'
            GROUP BY actual_label
            """
            self.cursor.execute(query)
            print(f"每日统计已保存: {date_str}")

        except Exception as e:
            print(f"保存每日统计失败: {e}")

    def list_partitions(self) -> List[str]:
        """
        列出所有分区

        Returns:
            分区列表
        """
        if not self._connected:
            return []

        try:
            self.cursor.execute(f"SHOW PARTITIONS {self.table_name}")
            partitions = [row[0].replace('dt=', '') for row in self.cursor.fetchall()]
            return partitions
        except Exception as e:
            print(f"列出分区失败: {e}")
            return []

    def drop_partition(self, date_str: str):
        """
        删除指定分区

        Args:
            date_str: 日期字符串
        """
        if not self._connected:
            return

        try:
            self.cursor.execute(
                f"ALTER TABLE {self.table_name} DROP IF EXISTS PARTITION (dt='{date_str}')"
            )
            print(f"分区 {date_str} 已删除")
        except Exception as e:
            print(f"删除分区失败: {e}")

    def close(self):
        """关闭连接"""
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        self._connected = False
        print("Hive 连接已关闭")


# 全局实例
_hive_store = None


def get_hive_store() -> HiveStore:
    """获取 Hive 存储实例"""
    global _hive_store
    if _hive_store is None:
        _hive_store = HiveStore()
    return _hive_store


if __name__ == "__main__":
    # 测试
    store = HiveStore()

    if store._connected:
        # 测试插入
        test_result = {
            'event_id': 'test-001',
            'content': '3750 648 900 3731 6109',
            'actual_label': '财经',
            'predicted_label': '财经',
            'confidence': 0.95,
            'is_correct': True,
            'process_time_ms': 25.5,
            'batch_id': 'batch_001',
            'timestamp': datetime.now().isoformat()
        }

        print("\n测试插入...")
        success = store.insert_result(test_result)
        print(f"插入结果: {'成功' if success else '失败'}")

        print("\n测试统计查询...")
        stats = store.get_daily_statistics()
        print(f"今日统计: {stats}")

        print("\n测试类别统计...")
        cat_stats = store.get_category_statistics()
        for cs in cat_stats[:5]:
            print(f"  {cs['category']}: {cs['total_count']}条, 准确率 {cs['accuracy']}%")

        print("\n测试分区列表...")
        partitions = store.list_partitions()
        print(f"分区: {partitions}")

        store.close()
    else:
        print("Hive 未连接，跳过测试")
