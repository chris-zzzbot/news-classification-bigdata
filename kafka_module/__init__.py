# -*- coding: utf-8 -*-
"""
Kafka模块
"""
from .producer import NewsProducer
from .consumer import NewsConsumer

__all__ = ['NewsProducer', 'NewsConsumer']
