# -*- coding: utf-8 -*-
"""
统计接口路由
"""
import os
import sys
from typing import Optional
from fastapi import APIRouter, Query

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from hive_analysis.utils import MockHiveAnalyzer
from config.model_config import ModelConfig

router = APIRouter()

# 初始化分析器
analyzer = MockHiveAnalyzer()


@router.get("/overview", summary="总体概览统计")
async def get_overview():
    """获取系统总体统计概览"""
    stats = analyzer.get_overall_stats()
    return {
        "code": 0,
        "data": stats
    }


@router.get("/category-distribution", summary="类别分布统计")
async def get_category_distribution():
    """获取各类别新闻数量分布"""
    distribution = analyzer.get_category_distribution()
    return {
        "code": 0,
        "data": {
            "categories": [item['category'] for item in distribution],
            "counts": [item['count'] for item in distribution],
            "details": distribution
        }
    }


@router.get("/accuracy", summary="分类准确率统计")
async def get_accuracy():
    """获取各类别分类准确率"""
    accuracy_data = analyzer.get_classification_accuracy()
    return {
        "code": 0,
        "data": {
            "categories": [item['category'] for item in accuracy_data],
            "accuracies": [item['accuracy'] for item in accuracy_data],
            "details": accuracy_data
        }
    }


@router.get("/hourly-trend", summary="小时趋势统计")
async def get_hourly_trend(hours: int = Query(default=24, ge=1, le=168)):
    """
    获取按小时的新闻分类趋势

    - **hours**: 查询最近多少小时的数据(1-168,默认24)
    """
    hourly_data = analyzer.get_hourly_stats(hours)

    # 按小时分组
    grouped = {}
    for item in hourly_data:
        hour = item['hour']
        if hour not in grouped:
            grouped[hour] = {}
        grouped[hour][item['category']] = item['count']

    return {
        "code": 0,
        "data": {
            "hours": list(grouped.keys()),
            "series": grouped,
            "categories": ModelConfig.CATEGORIES
        }
    }


@router.get("/confusion-matrix", summary="混淆矩阵")
async def get_confusion_matrix():
    """获取分类混淆矩阵"""
    matrix_data = analyzer.get_confusion_matrix()

    # 构建矩阵
    categories = ModelConfig.CATEGORIES
    matrix = [[0] * len(categories) for _ in categories]

    for item in matrix_data:
        if item['original_label'] in categories and item['predicted_label'] in categories:
            i = categories.index(item['original_label'])
            j = categories.index(item['predicted_label'])
            matrix[i][j] = item['count']

    return {
        "code": 0,
        "data": {
            "categories": categories,
            "matrix": matrix
        }
    }


@router.get("/text-length", summary="文本长度统计")
async def get_text_length_stats():
    """获取各类别文本长度统计"""
    # 模拟数据
    import random
    stats = [
        {
            "category": cat,
            "avg_length": random.randint(500, 1500),
            "max_length": random.randint(3000, 5000),
            "min_length": random.randint(50, 200)
        }
        for cat in ModelConfig.CATEGORIES
    ]

    return {
        "code": 0,
        "data": stats
    }


@router.get("/daily-stats", summary="每日统计")
async def get_daily_stats(days: int = Query(default=7, ge=1, le=30)):
    """
    获取每日统计数据

    - **days**: 查询最近多少天的数据(1-30,默认7)
    """
    import random
    from datetime import datetime, timedelta

    # 模拟每日数据
    daily_data = []
    today = datetime.now()

    for d in range(days):
        date = today - timedelta(days=d)
        date_str = date.strftime('%Y-%m-%d')
        daily_data.append({
            "date": date_str,
            "total": random.randint(5000, 10000),
            "accuracy": round(random.uniform(88, 96), 2)
        })

    daily_data.reverse()

    return {
        "code": 0,
        "data": {
            "dates": [item['date'] for item in daily_data],
            "totals": [item['total'] for item in daily_data],
            "accuracies": [item['accuracy'] for item in daily_data]
        }
    }
