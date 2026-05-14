# -*- coding: utf-8 -*-
"""
Hive工具函数 - 连接Hive执行分析查询
"""
import os
import sys
from typing import List, Dict, Optional, Any

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.db_config import DBConfig

# 尝试导入Hive连接库
try:
    from pyhive import hive
    PYHIVE_AVAILABLE = True
except ImportError:
    PYHIVE_AVAILABLE = False


class HiveClient:
    """Hive客户端"""

    def __init__(self):
        self.connection = None
        self.cursor = None

    def connect(self):
        """连接Hive"""
        if not PYHIVE_AVAILABLE:
            raise ImportError("请先安装pyhive: pip install pyhive")

        self.connection = hive.Connection(
            host=DBConfig.HIVE_HOST,
            port=DBConfig.HIVE_PORT,
            username=DBConfig.HIVE_USERNAME,
            database=DBConfig.HIVE_DATABASE
        )
        self.cursor = self.connection.cursor()
        print(f"已连接到Hive: {DBConfig.HIVE_HOST}:{DBConfig.HIVE_PORT}")

    def execute(self, sql: str) -> None:
        """执行SQL"""
        if self.cursor is None:
            self.connect()
        self.cursor.execute(sql)

    def fetchall(self) -> List[tuple]:
        """获取所有结果"""
        return self.cursor.fetchall()

    def fetchone(self) -> Optional[tuple]:
        """获取一条结果"""
        return self.cursor.fetchone()

    def query(self, sql: str) -> List[Dict]:
        """执行查询并返回字典列表"""
        self.execute(sql)
        columns = [desc[0] for desc in self.cursor.description]
        results = []
        for row in self.fetchall():
            results.append(dict(zip(columns, row)))
        return results

    def close(self):
        """关闭连接"""
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
        print("Hive连接已关闭")


class HiveAnalyzer:
    """Hive数据分析器"""

    def __init__(self):
        self.client = HiveClient()

    def get_category_distribution(self) -> List[Dict]:
        """获取类别分布"""
        sql = """
        SELECT
            label AS category,
            COUNT(*) AS count
        FROM news_raw
        GROUP BY label
        ORDER BY count DESC
        """
        return self.client.query(sql)

    def get_classification_accuracy(self) -> List[Dict]:
        """获取分类准确率"""
        sql = """
        SELECT
            original_label AS category,
            COUNT(*) AS total,
            SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) AS correct,
            ROUND(SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS accuracy
        FROM news_classified
        GROUP BY original_label
        ORDER BY accuracy DESC
        """
        return self.client.query(sql)

    def get_hourly_stats(self, hours: int = 24) -> List[Dict]:
        """获取小时统计"""
        sql = f"""
        SELECT
            DATE_FORMAT(process_time, 'yyyy-MM-dd HH:00:00') AS hour,
            predicted_label AS category,
            COUNT(*) AS count
        FROM news_classified
        WHERE process_time >= DATE_SUB(CURRENT_TIMESTAMP(), INTERVAL {hours} HOUR)
        GROUP BY DATE_FORMAT(process_time, 'yyyy-MM-dd HH:00:00'), predicted_label
        ORDER BY hour, category
        """
        return self.client.query(sql)

    def get_confusion_matrix(self) -> List[Dict]:
        """获取混淆矩阵"""
        sql = """
        SELECT
            original_label,
            predicted_label,
            COUNT(*) AS count
        FROM news_classified
        GROUP BY original_label, predicted_label
        ORDER BY original_label, predicted_label
        """
        return self.client.query(sql)

    def get_text_length_stats(self) -> List[Dict]:
        """获取文本长度统计"""
        sql = """
        SELECT
            label AS category,
            AVG(LENGTH(content)) AS avg_length,
            MAX(LENGTH(content)) AS max_length,
            MIN(LENGTH(content)) AS min_length,
            COUNT(*) AS total_count
        FROM news_raw
        GROUP BY label
        """
        return self.client.query(sql)

    def get_realtime_stats(self) -> List[Dict]:
        """获取实时统计"""
        sql = """
        SELECT
            category,
            count,
            update_time
        FROM realtime_stats
        ORDER BY update_time DESC
        LIMIT 100
        """
        return self.client.query(sql)


# 模拟Hive分析(不需要实际连接Hive)
class MockHiveAnalyzer:
    """模拟Hive分析器(用于测试和演示)"""

    def __init__(self):
        self.categories = ['体育', '财经', '房产', '家居', '教育', '科技', '时尚', '时政', '游戏', '娱乐']

    def get_category_distribution(self) -> List[Dict]:
        """模拟类别分布"""
        import random
        return [
            {'category': cat, 'count': random.randint(4000, 7000)}
            for cat in self.categories
        ]

    def get_classification_accuracy(self) -> List[Dict]:
        """模拟分类准确率"""
        import random
        return [
            {
                'category': cat,
                'total': random.randint(4000, 7000),
                'correct': random.randint(3500, 6500),
                'accuracy': round(random.uniform(85, 98), 2)
            }
            for cat in self.categories
        ]

    def get_hourly_stats(self, hours: int = 24) -> List[Dict]:
        """模拟小时统计"""
        import random
        from datetime import datetime, timedelta

        results = []
        now = datetime.now()
        for h in range(hours):
            hour = now - timedelta(hours=h)
            hour_str = hour.strftime('%Y-%m-%d %H:00:00')
            for cat in self.categories:
                results.append({
                    'hour': hour_str,
                    'category': cat,
                    'count': random.randint(10, 100)
                })
        return results

    def get_confusion_matrix(self) -> List[Dict]:
        """模拟混淆矩阵"""
        import random
        results = []
        for orig in self.categories:
            for pred in self.categories:
                count = random.randint(500, 600) if orig == pred else random.randint(0, 50)
                results.append({
                    'original_label': orig,
                    'predicted_label': pred,
                    'count': count
                })
        return results

    def get_overall_stats(self) -> Dict:
        """获取总体统计"""
        import random
        return {
            'total_news': 65000,
            'classified_news': 65000,
            'accuracy': round(random.uniform(90, 95), 2),
            'categories': len(self.categories)
        }


if __name__ == '__main__':
    # 测试模拟分析器
    analyzer = MockHiveAnalyzer()

    print("类别分布:")
    for item in analyzer.get_category_distribution():
        print(f"  {item['category']}: {item['count']}")

    print("\n分类准确率:")
    for item in analyzer.get_classification_accuracy():
        print(f"  {item['category']}: {item['accuracy']}%")

    print("\n总体统计:")
    stats = analyzer.get_overall_stats()
    for key, value in stats.items():
        print(f"  {key}: {value}")
