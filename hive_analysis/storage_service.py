# -*- coding: utf-8 -*-
"""
数据存储服务
包括：PostgreSQL存储、Hive存储、统一存储接口
"""
import os
import sys
from datetime import datetime
from typing import Dict, List, Optional
from dataclasses import dataclass, asdict
import json

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.db_config import DBConfig


@dataclass
class ClassificationRecord:
    """分类记录"""
    id: Optional[int] = None
    content: str = ""
    actual_label: str = ""
    predicted_label: str = ""
    confidence: float = 0.0
    probabilities: Dict[str, float] = None
    is_correct: bool = False
    process_time_ms: float = 0.0
    created_at: datetime = None
    batch_id: str = ""

    def to_dict(self) -> dict:
        d = asdict(self)
        if self.probabilities:
            d['probabilities'] = json.dumps(self.probabilities)
        if self.created_at:
            d['created_at'] = self.created_at.isoformat()
        return d


class PostgresStorage:
    """PostgreSQL存储服务"""

    def __init__(self):
        self.connection = None
        self.cursor = None

    def connect(self):
        """连接数据库"""
        try:
            import psycopg2
            self.connection = psycopg2.connect(
                host=DBConfig.POSTGRES_HOST,
                port=DBConfig.POSTGRES_PORT,
                database=DBConfig.POSTGRES_NEWS_DB,
                user=DBConfig.POSTGRES_USERNAME,
                password=DBConfig.POSTGRES_PASSWORD
            )
            self.cursor = self.connection.cursor()
            print(f"PostgreSQL连接成功: {DBConfig.POSTGRES_HOST}:{DBConfig.POSTGRES_PORT}")
            return True
        except ImportError:
            print("需要安装psycopg2: pip install psycopg2-binary")
            return False
        except Exception as e:
            print(f"PostgreSQL连接失败: {e}")
            return False

    def init_tables(self):
        """初始化数据表"""
        if not self.connection:
            if not self.connect():
                return False

        create_tables_sql = """
        -- 分类结果表
        CREATE TABLE IF NOT EXISTS classification_results (
            id SERIAL PRIMARY KEY,
            content TEXT NOT NULL,
            actual_label VARCHAR(50),
            predicted_label VARCHAR(50) NOT NULL,
            confidence FLOAT,
            probabilities JSONB,
            is_correct BOOLEAN,
            process_time_ms FLOAT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            batch_id VARCHAR(100)
        );

        -- 分类统计表(按天)
        CREATE TABLE IF NOT EXISTS daily_statistics (
            id SERIAL PRIMARY KEY,
            stat_date DATE NOT NULL,
            category VARCHAR(50) NOT NULL,
            total_count INTEGER DEFAULT 0,
            correct_count INTEGER DEFAULT 0,
            accuracy FLOAT,
            avg_confidence FLOAT,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(stat_date, category)
        );

        -- 批次信息表
        CREATE TABLE IF NOT EXISTS batch_info (
            id SERIAL PRIMARY KEY,
            batch_id VARCHAR(100) UNIQUE NOT NULL,
            source VARCHAR(50),
            total_records INTEGER,
            correct_records INTEGER,
            accuracy FLOAT,
            start_time TIMESTAMP,
            end_time TIMESTAMP,
            status VARCHAR(20) DEFAULT 'running'
        );

        -- 创建索引
        CREATE INDEX IF NOT EXISTS idx_results_created_at ON classification_results(created_at);
        CREATE INDEX IF NOT EXISTS idx_results_batch_id ON classification_results(batch_id);
        CREATE INDEX IF NOT EXISTS idx_results_predicted ON classification_results(predicted_label);
        CREATE INDEX IF NOT EXISTS idx_daily_stats_date ON daily_statistics(stat_date);
        """

        try:
            self.cursor.execute(create_tables_sql)
            self.connection.commit()
            print("PostgreSQL数据表初始化成功")
            return True
        except Exception as e:
            print(f"创建表失败: {e}")
            self.connection.rollback()
            return False

    def insert_record(self, record: ClassificationRecord) -> bool:
        """插入单条记录"""
        if not self.connection:
            if not self.connect():
                return False

        sql = """
        INSERT INTO classification_results
        (content, actual_label, predicted_label, confidence, probabilities,
         is_correct, process_time_ms, batch_id)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING id
        """

        try:
            probs_json = json.dumps(record.probabilities) if record.probabilities else None
            self.cursor.execute(sql, (
                record.content[:5000],  # 限制长度
                record.actual_label,
                record.predicted_label,
                record.confidence,
                probs_json,
                record.is_correct,
                record.process_time_ms,
                record.batch_id
            ))
            self.connection.commit()
            return True
        except Exception as e:
            print(f"插入记录失败: {e}")
            self.connection.rollback()
            return False

    def insert_batch(self, records: List[ClassificationRecord]) -> int:
        """批量插入记录"""
        if not self.connection:
            if not self.connect():
                return 0

        sql = """
        INSERT INTO classification_results
        (content, actual_label, predicted_label, confidence, probabilities,
         is_correct, process_time_ms, batch_id)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """

        try:
            data = []
            for r in records:
                probs_json = json.dumps(r.probabilities) if r.probabilities else None
                data.append((
                    r.content[:5000],
                    r.actual_label,
                    r.predicted_label,
                    r.confidence,
                    probs_json,
                    r.is_correct,
                    r.process_time_ms,
                    r.batch_id
                ))

            self.cursor.executemany(sql, data)
            self.connection.commit()
            return len(records)
        except Exception as e:
            print(f"批量插入失败: {e}")
            self.connection.rollback()
            return 0

    def update_daily_stats(self, stat_date: str, category: str,
                           total: int, correct: int, avg_conf: float):
        """更新每日统计"""
        if not self.connection:
            if not self.connect():
                return

        sql = """
        INSERT INTO daily_statistics (stat_date, category, total_count, correct_count, accuracy, avg_confidence)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (stat_date, category)
        DO UPDATE SET
            total_count = EXCLUDED.total_count,
            correct_count = EXCLUDED.correct_count,
            accuracy = EXCLUDED.accuracy,
            avg_confidence = EXCLUDED.avg_confidence,
            updated_at = CURRENT_TIMESTAMP
        """

        try:
            accuracy = correct / total if total > 0 else 0
            self.cursor.execute(sql, (stat_date, category, total, correct, accuracy, avg_conf))
            self.connection.commit()
        except Exception as e:
            print(f"更新统计失败: {e}")
            self.connection.rollback()

    def get_statistics(self, start_date: str = None, end_date: str = None) -> Dict:
        """获取统计数据"""
        if not self.connection:
            if not self.connect():
                return {}

        # 总体统计
        sql = "SELECT COUNT(*), SUM(CASE WHEN is_correct THEN 1 ELSE 0 END), AVG(confidence) FROM classification_results"
        self.cursor.execute(sql)
        total, correct, avg_conf = self.cursor.fetchone()

        # 各类别统计
        sql = """
        SELECT predicted_label, COUNT(*), SUM(CASE WHEN is_correct THEN 1 ELSE 0 END)
        FROM classification_results
        GROUP BY predicted_label
        """
        self.cursor.execute(sql)
        category_stats = {}
        for label, cnt, corr in self.cursor.fetchall():
            category_stats[label] = {
                'total': cnt,
                'correct': corr or 0,
                'accuracy': (corr or 0) / cnt if cnt > 0 else 0
            }

        return {
            'total_records': total or 0,
            'correct_records': correct or 0,
            'overall_accuracy': (correct or 0) / total if total else 0,
            'avg_confidence': avg_conf or 0,
            'category_stats': category_stats
        }

    def close(self):
        """关闭连接"""
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        print("PostgreSQL连接已关闭")


class HiveStorage:
    """Hive存储服务"""

    def __init__(self):
        self.connection = None
        self.cursor = None

    def connect(self):
        """连接Hive"""
        try:
            from pyhive import hive
            params = DBConfig.get_hive_connection_params()
            self.connection = hive.Connection(
                host=params['host'],
                port=params['port'],
                database=params['database'],
                username=params['username']
            )
            self.cursor = self.connection.cursor()
            print(f"Hive连接成功: {params['host']}:{params['port']}")
            return True
        except ImportError:
            print("需要安装pyhive: pip install pyhive")
            return False
        except Exception as e:
            print(f"Hive连接失败: {e}")
            return False

    def init_tables(self):
        """初始化Hive表"""
        if not self.connection:
            if not self.connect():
                return False

        # 创建数据库
        create_db = f"CREATE DATABASE IF NOT EXISTS {DBConfig.HIVE_DATABASE}"

        # 分类结果表（分区表，按日期分区）
        create_results_table = f"""
        CREATE TABLE IF NOT EXISTS {DBConfig.HIVE_DATABASE}.classification_results (
            record_id STRING,
            content STRING,
            actual_label STRING,
            predicted_label STRING,
            confidence DOUBLE,
            probabilities STRING,
            is_correct BOOLEAN,
            process_time_ms DOUBLE,
            batch_id STRING,
            created_at TIMESTAMP
        )
        PARTITIONED BY (dt STRING)
        STORED AS PARQUET
        """

        # 原始新闻表
        create_news_table = f"""
        CREATE TABLE IF NOT EXISTS {DBConfig.HIVE_DATABASE}.news_raw (
            news_id STRING,
            category STRING,
            content STRING,
            source STRING,
            load_time TIMESTAMP
        )
        PARTITIONED BY (dt STRING)
        STORED AS PARQUET
        """

        # 统计聚合表
        create_stats_table = f"""
        CREATE TABLE IF NOT EXISTS {DBConfig.HIVE_DATABASE}.daily_stats (
            stat_date STRING,
            category STRING,
            total_count BIGINT,
            correct_count BIGINT,
            accuracy DOUBLE,
            avg_confidence DOUBLE
        )
        STORED AS PARQUET
        """

        try:
            self.cursor.execute(create_db)
            self.cursor.execute(create_results_table)
            self.cursor.execute(create_news_table)
            self.cursor.execute(create_stats_table)
            print("Hive数据表初始化成功")
            return True
        except Exception as e:
            print(f"Hive创建表失败: {e}")
            return False

    def insert_results(self, records: List[ClassificationRecord], partition_date: str = None):
        """插入分类结果到Hive"""
        if not self.connection:
            if not self.connect():
                return 0

        if partition_date is None:
            partition_date = datetime.now().strftime('%Y-%m-%d')

        # 使用INSERT语句
        insert_sql = f"""
        INSERT INTO TABLE {DBConfig.HIVE_DATABASE}.classification_results
        PARTITION (dt='{partition_date}')
        VALUES
        """

        values = []
        for r in records:
            probs_str = json.dumps(r.probabilities) if r.probabilities else '{}'
            created = r.created_at.strftime('%Y-%m-%d %H:%M:%S') if r.created_at else datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            values.append(
                f"('{r.id}', '{r.content[:1000].replace(chr(39), '')}', "
                f"'{r.actual_label}', '{r.predicted_label}', {r.confidence}, "
                f"'{probs_str}', {str(r.is_correct).lower()}, {r.process_time_ms}, "
                f"'{r.batch_id}', '{created}')"
            )

        if not values:
            return 0

        try:
            full_sql = insert_sql + ', '.join(values)
            self.cursor.execute(full_sql)
            return len(records)
        except Exception as e:
            print(f"Hive插入失败: {e}")
            return 0

    def run_aggregation(self, date: str = None):
        """运行聚合统计"""
        if not self.connection:
            if not self.connect():
                return

        if date is None:
            date = datetime.now().strftime('%Y-%m-%d')

        # 聚合SQL
        agg_sql = f"""
        INSERT OVERWRITE TABLE {DBConfig.HIVE_DATABASE}.daily_stats
        SELECT
            '{date}' as stat_date,
            predicted_label as category,
            COUNT(*) as total_count,
            SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) as correct_count,
            AVG(CASE WHEN is_correct THEN 1.0 ELSE 0.0 END) as accuracy,
            AVG(confidence) as avg_confidence
        FROM {DBConfig.HIVE_DATABASE}.classification_results
        WHERE dt = '{date}'
        GROUP BY predicted_label
        """

        try:
            self.cursor.execute(agg_sql)
            print(f"Hive聚合统计完成: {date}")
        except Exception as e:
            print(f"Hive聚合失败: {e}")

    def get_category_distribution(self) -> Dict:
        """获取类别分布"""
        if not self.connection:
            if not self.connect():
                return {}

        sql = f"""
        SELECT predicted_label, COUNT(*) as cnt
        FROM {DBConfig.HIVE_DATABASE}.classification_results
        GROUP BY predicted_label
        ORDER BY cnt DESC
        """

        try:
            self.cursor.execute(sql)
            result = {}
            for row in self.cursor.fetchall():
                result[row[0]] = row[1]
            return result
        except Exception as e:
            print(f"查询失败: {e}")
            return {}

    def close(self):
        """关闭连接"""
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        print("Hive连接已关闭")


class StorageService:
    """统一存储服务"""

    def __init__(self, use_postgres: bool = True, use_hive: bool = False):
        self.postgres = PostgresStorage() if use_postgres else None
        self.hive = HiveStorage() if use_hive else None
        self.buffer = []
        self.buffer_size = 100  # 缓冲区大小

    def init(self):
        """初始化存储"""
        if self.postgres:
            self.postgres.connect()
            self.postgres.init_tables()
        if self.hive:
            self.hive.connect()
            self.hive.init_tables()

    def save_record(self, record: ClassificationRecord, immediate: bool = False):
        """保存分类记录"""
        self.buffer.append(record)

        if immediate or len(self.buffer) >= self.buffer_size:
            self.flush()

    def flush(self):
        """刷新缓冲区到存储"""
        if not self.buffer:
            return

        if self.postgres:
            count = self.postgres.insert_batch(self.buffer)
            print(f"已保存 {count} 条记录到PostgreSQL")

        if self.hive:
            count = self.hive.insert_results(self.buffer)
            print(f"已保存 {count} 条记录到Hive")

        self.buffer.clear()

    def get_statistics(self) -> Dict:
        """获取统计数据"""
        if self.postgres:
            return self.postgres.get_statistics()
        return {}

    def close(self):
        """关闭连接"""
        self.flush()  # 先刷新缓冲区
        if self.postgres:
            self.postgres.close()
        if self.hive:
            self.hive.close()


# 全局存储服务实例
_storage_service: Optional[StorageService] = None


def get_storage_service(use_postgres: bool = True, use_hive: bool = False) -> StorageService:
    """获取存储服务单例"""
    global _storage_service
    if _storage_service is None:
        _storage_service = StorageService(use_postgres=use_postgres, use_hive=use_hive)
        _storage_service.init()
    return _storage_service


if __name__ == '__main__':
    # 测试存储服务
    print("测试PostgreSQL存储...")
    storage = PostgresStorage()
    if storage.connect():
        storage.init_tables()

        # 测试插入
        record = ClassificationRecord(
            content="这是一条测试新闻",
            actual_label="科技",
            predicted_label="科技",
            confidence=0.95,
            is_correct=True,
            batch_id="test_batch_001"
        )
        storage.insert_record(record)

        # 获取统计
        stats = storage.get_statistics()
        print(f"统计数据: {stats}")

        storage.close()
