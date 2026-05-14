# -*- coding: utf-8 -*-
"""
HDFS 配置模块

定义HDFS连接配置和路径规范
"""
import os


class HDFSConfig:
    """HDFS 配置类"""

    # HDFS连接配置
    HDFS_HOST = os.environ.get('HDFS_HOST', 'localhost')
    HDFS_PORT = int(os.environ.get('HDFS_PORT', 9000))
    HDFS_USER = os.environ.get('HDFS_USER', 'hadoop')

    # HDFS NameNode地址
    NAMENODE_URL = f"hdfs://{HDFS_HOST}:{HDFS_PORT}"

    # HDFS路径规范
    HDFS_BASE_DIR = '/user/news_classification'

    # 原始数据目录
    HDFS_RAW_DIR = f'{HDFS_BASE_DIR}/raw'
    HDFS_RAW_DATA = f'{HDFS_RAW_DIR}/train_set.csv'

    # 清洗后数据目录
    HDFS_PROCESSED_DIR = f'{HDFS_BASE_DIR}/processed'
    HDFS_TRAIN_DATA = f'{HDFS_PROCESSED_DIR}/train.csv'
    HDFS_VAL_DATA = f'{HDFS_PROCESSED_DIR}/val.csv'
    HDFS_TEST_DATA = f'{HDFS_PROCESSED_DIR}/test.csv'

    # 模型保存目录
    HDFS_MODEL_DIR = f'{HDFS_BASE_DIR}/models'
    HDFS_SPARK_MODEL = f'{HDFS_MODEL_DIR}/spark_naive_bayes_model'

    # 结果输出目录
    HDFS_OUTPUT_DIR = f'{HDFS_BASE_DIR}/output'
    HDFS_PREDICTION_OUTPUT = f'{HDFS_OUTPUT_DIR}/predictions'

    @classmethod
    def get_full_path(cls, hdfs_path: str) -> str:
        """
        获取完整的HDFS路径

        Args:
            hdfs_path: HDFS相对路径

        Returns:
            完整的HDFS URL
        """
        if hdfs_path.startswith('hdfs://'):
            return hdfs_path
        return f"{cls.NAMENODE_URL}{hdfs_path}"

    @classmethod
    def get_spark_path(cls, hdfs_path: str) -> str:
        """
        获取Spark可以直接读取的HDFS路径

        Args:
            hdfs_path: HDFS路径

        Returns:
            Spark格式的路径
        """
        return cls.get_full_path(hdfs_path)
