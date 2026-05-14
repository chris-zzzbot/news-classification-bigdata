# -*- coding: utf-8 -*-
"""
存储配置 - 控制数据写入策略，避免性能瓶颈
"""
import os


class StorageConfig:
    """存储配置"""

    # ==================== 启用/禁用存储 ====================

    # Redis：实时缓存（推荐始终启用，性能影响小）
    ENABLE_REDIS = True

    # PostgreSQL：关系型数据库（中等性能影响）
    ENABLE_POSTGRES = os.getenv('ENABLE_POSTGRES', 'false').lower() == 'true'

    # HBase：NoSQL 存储（中等性能影响）
    ENABLE_HBASE = os.getenv('ENABLE_HBASE', 'false').lower() == 'true'

    # Hive：数据仓库（较大性能影响，建议批量写入）
    ENABLE_HIVE = os.getenv('ENABLE_HIVE', 'false').lower() == 'true'


    # ==================== 批量写入配置 ====================

    # 批量写入缓冲区大小（条数）
    BATCH_SIZE = int(os.getenv('BATCH_SIZE', '100'))

    # 批量写入超时时间（秒）- 即使未达到批量大小也会写入
    BATCH_TIMEOUT = int(os.getenv('BATCH_TIMEOUT', '10'))

    # HBase 批量写入大小
    HBASE_BATCH_SIZE = int(os.getenv('HBASE_BATCH_SIZE', '50'))

    # Hive 批量写入大小
    HIVE_BATCH_SIZE = int(os.getenv('HIVE_BATCH_SIZE', '200'))


    # ==================== 性能优化 ====================

    # 异步写入（使用后台线程）
    ASYNC_WRITE = os.getenv('ASYNC_WRITE', 'true').lower() == 'true'

    # 写入队列大小（条数）
    WRITE_QUEUE_SIZE = int(os.getenv('WRITE_QUEUE_SIZE', '1000'))

    # 采样率（0.0-1.0）- 只保存部分数据到 Hive（降低写入压力）
    HIVE_SAMPLE_RATE = float(os.getenv('HIVE_SAMPLE_RATE', '0.1'))  # 默认只保存 10%

    # 是否启用数据压缩
    ENABLE_COMPRESSION = os.getenv('ENABLE_COMPRESSION', 'true').lower() == 'true'


    # ==================== 数据保留策略 ====================

    # Redis 保留最近 N 条记录
    REDIS_MAX_RECORDS = int(os.getenv('REDIS_MAX_RECORDS', '100'))

    # HBase TTL（秒）- 数据保留时间，0 表示永久保留
    HBASE_TTL = int(os.getenv('HBASE_TTL', '0'))


    @classmethod
    def get_summary(cls) -> str:
        """获取配置摘要"""
        return f"""
存储配置:
  Redis:      {'✓ 启用' if cls.ENABLE_REDIS else '✗ 禁用'}
  PostgreSQL: {'✓ 启用' if cls.ENABLE_POSTGRES else '✗ 禁用'}
  HBase:      {'✓ 启用' if cls.ENABLE_HBASE else '✗ 禁用'}
  Hive:       {'✓ 启用' if cls.ENABLE_HIVE else '✗ 禁用'} (采样率: {cls.HIVE_SAMPLE_RATE*100:.0f}%)

性能优化:
  批量大小:   {cls.BATCH_SIZE} 条
  异步写入:   {'✓ 启用' if cls.ASYNC_WRITE else '✗ 禁用'}
  队列大小:   {cls.WRITE_QUEUE_SIZE} 条
  Hive采样:   {cls.HIVE_SAMPLE_RATE*100:.0f}% (每 {int(1/cls.HIVE_SAMPLE_RATE) if cls.HIVE_SAMPLE_RATE > 0 else 0} 条保存1条)
"""


# ==================== 预定义配置方案 ====================

class StorageProfiles:
    """预定义存储方案"""

    @staticmethod
    def development():
        """开发模式 - 只用 Redis，最快"""
        return {
            'ENABLE_REDIS': True,
            'ENABLE_POSTGRES': False,
            'ENABLE_HBASE': False,
            'ENABLE_HIVE': False
        }

    @staticmethod
    def demo():
        """演示模式 - Redis + 少量存储"""
        return {
            'ENABLE_REDIS': True,
            'ENABLE_POSTGRES': False,
            'ENABLE_HBASE': True,
            'ENABLE_HIVE': False,
            'HBASE_BATCH_SIZE': 100,
            'BATCH_TIMEOUT': 30
        }

    @staticmethod
    def production():
        """生产模式 - 全部启用 + 优化"""
        return {
            'ENABLE_REDIS': True,
            'ENABLE_POSTGRES': True,
            'ENABLE_HBASE': True,
            'ENABLE_HIVE': True,
            'ASYNC_WRITE': True,
            'BATCH_SIZE': 200,
            'HBASE_BATCH_SIZE': 100,
            'HIVE_BATCH_SIZE': 500,
            'HIVE_SAMPLE_RATE': 0.1,  # 只保存 10% 到 Hive
            'BATCH_TIMEOUT': 10
        }

    @staticmethod
    def light():
        """轻量模式 - 只保存重要数据"""
        return {
            'ENABLE_REDIS': True,
            'ENABLE_POSTGRES': False,
            'ENABLE_HBASE': True,
            'ENABLE_HIVE': False,
            'HBASE_BATCH_SIZE': 50,
            'HIVE_SAMPLE_RATE': 0.05  # 只保存 5%
        }


if __name__ == '__main__':
    # 测试
    print(StorageConfig.get_summary())

    print("\n预定义方案:")
    print("  development:", StorageProfiles.development())
    print("  demo:", StorageProfiles.demo())
    print("  production:", StorageProfiles.production())
    print("  light:", StorageProfiles.light())
