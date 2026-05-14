# -*- coding: utf-8 -*-
"""
数据库配置 - 适配bigdata-stack集群环境

集群地址:
- PostgreSQL: localhost:5432 (外部访问)
- Hive: localhost:10000 (外部访问)
- Kafka: localhost:29092, localhost:29093 (外部访问)
- Redis: localhost:6379 (需要添加到docker-compose)
"""
import os


class DBConfig:
    """数据库配置"""

    # ==================== PostgreSQL配置 ====================
    # 外部访问使用 localhost:5433，Docker内部使用 hive-metastore-db:5432
    POSTGRES_HOST = os.getenv('POSTGRES_HOST', 'localhost')
    POSTGRES_PORT = int(os.getenv('POSTGRES_PORT', 5433))
    POSTGRES_DATABASE = os.getenv('POSTGRES_DB', 'metastore')
    POSTGRES_USERNAME = os.getenv('POSTGRES_USER', 'hive')
    POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'hivepassword')

    # 业务数据库（存储分类结果）- 需要在PostgreSQL中创建
    POSTGRES_NEWS_DB = os.getenv('POSTGRES_NEWS_DB', 'news_classification')

    # ==================== Hive配置 ====================
    HIVE_HOST = os.getenv('HIVE_HOST', 'localhost')
    HIVE_PORT = int(os.getenv('HIVE_PORT', 10000))
    HIVE_DATABASE = os.getenv('HIVE_DATABASE', 'news_classification')
    HIVE_USERNAME = os.getenv('HIVE_USER', 'hive')
    HIVE_PASSWORD = os.getenv('HIVE_PASSWORD', '')

    # Hive Metastore Thrift服务
    HIVE_METASTORE_HOST = os.getenv('HIVE_METASTORE_HOST', 'localhost')
    HIVE_METASTORE_PORT = int(os.getenv('HIVE_METASTORE_PORT', 9083))

    # ==================== Redis配置 ====================
    REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
    REDIS_PORT = int(os.getenv('REDIS_PORT', 6379))
    REDIS_DB = int(os.getenv('REDIS_DB', 0))
    REDIS_PASSWORD = os.getenv('REDIS_PASSWORD', None)

    # ==================== 连接URL ====================
    @classmethod
    def get_postgres_url(cls, database: str = None) -> str:
        """获取PostgreSQL连接URL"""
        db = database or cls.POSTGRES_NEWS_DB
        return f"postgresql://{cls.POSTGRES_USERNAME}:{cls.POSTGRES_PASSWORD}@{cls.POSTGRES_HOST}:{cls.POSTGRES_PORT}/{db}"

    @classmethod
    def get_postgres_async_url(cls, database: str = None) -> str:
        """获取PostgreSQL异步连接URL"""
        db = database or cls.POSTGRES_NEWS_DB
        return f"postgresql+asyncpg://{cls.POSTGRES_USERNAME}:{cls.POSTGRES_PASSWORD}@{cls.POSTGRES_HOST}:{cls.POSTGRES_PORT}/{db}"

    @classmethod
    def get_hive_url(cls) -> str:
        """获取Hive JDBC URL"""
        return f"jdbc:hive2://{cls.HIVE_HOST}:{cls.HIVE_PORT}/{cls.HIVE_DATABASE}"

    @classmethod
    def get_hive_connection_params(cls) -> dict:
        """获取PyHive连接参数"""
        return {
            'host': cls.HIVE_HOST,
            'port': cls.HIVE_PORT,
            'database': cls.HIVE_DATABASE,
            'username': cls.HIVE_USERNAME,
            'password': cls.HIVE_PASSWORD
        }

    @classmethod
    def get_redis_url(cls) -> str:
        """获取Redis连接URL"""
        if cls.REDIS_PASSWORD:
            return f"redis://:{cls.REDIS_PASSWORD}@{cls.REDIS_HOST}:{cls.REDIS_PORT}/{cls.REDIS_DB}"
        return f"redis://{cls.REDIS_HOST}:{cls.REDIS_PORT}/{cls.REDIS_DB}"


class HiveMetastoreConfig:
    """Hive Metastore配置"""
    METASTORE_DB_TYPE = 'postgres'
    METASTORE_CONNECTION_URL = (
        f"jdbc:postgresql://{DBConfig.POSTGRES_HOST}:{DBConfig.POSTGRES_PORT}/"
        f"{DBConfig.POSTGRES_DATABASE}"
    )
    METASTORE_CONNECTION_DRIVER = 'org.postgresql.Driver'
    METASTORE_CONNECTION_USER = DBConfig.POSTGRES_USERNAME
    METASTORE_CONNECTION_PASSWORD = DBConfig.POSTGRES_PASSWORD
