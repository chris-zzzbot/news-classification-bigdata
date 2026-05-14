# -*- coding: utf-8 -*-
"""
Flink配置
"""

class FlinkConfig:
    # Flink JobManager地址
    JOBMANAGER_HOST = 'localhost'
    JOBMANAGER_PORT = 8081

    # 并行度配置
    PARALLELISM = 2

    # Checkpoint配置
    CHECKPOINT_INTERVAL = 60000  # 毫秒
    CHECKPOINT_DIR = 'file:///tmp/flink-checkpoints'

    # 窗口配置
    WINDOW_SIZE_SECONDS = 60
    SLIDE_SIZE_SECONDS = 10

    # 状态后端
    STATE_BACKEND = 'filesystem'
