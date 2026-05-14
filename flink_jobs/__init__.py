# -*- coding: utf-8 -*-
"""
Flink流处理模块
"""
from .stream_processor import NewsStreamProcessor
from .batch_processor import NewsBatchProcessor

__all__ = ['NewsStreamProcessor', 'NewsBatchProcessor']
