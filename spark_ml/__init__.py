# -*- coding: utf-8 -*-
"""
Spark MLlib 模块

提供基于 Spark MLlib 的文本分类功能
"""
from .spark_trainer import SparkMLTrainer
from .spark_predictor import SparkMLPredictor, get_spark_predictor

__all__ = ['SparkMLTrainer', 'SparkMLPredictor', 'get_spark_predictor']
