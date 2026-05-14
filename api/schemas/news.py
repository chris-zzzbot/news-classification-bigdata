# -*- coding: utf-8 -*-
"""
新闻相关数据模型
"""
from typing import List, Optional
from pydantic import BaseModel, Field


class NewsClassifyRequest(BaseModel):
    """新闻分类请求"""
    content: str = Field(..., description="新闻文本内容", min_length=1, max_length=10000)
    return_proba: bool = Field(False, description="是否返回各类别概率")

    class Config:
        json_schema_extra = {
            "example": {
                "content": "今天的足球比赛非常精彩，主队以3:2战胜对手",
                "return_proba": True
            }
        }


class CategoryProbability(BaseModel):
    """类别概率"""
    category: str = Field(..., description="类别名称")
    probability: float = Field(..., description="概率值", ge=0, le=1)


class NewsClassifyResponse(BaseModel):
    """新闻分类响应"""
    predicted_label: str = Field(..., description="预测的类别")
    probabilities: Optional[List[CategoryProbability]] = Field(None, description="各类别概率分布")
    content_preview: Optional[str] = Field(None, description="内容预览")

    class Config:
        json_schema_extra = {
            "example": {
                "predicted_label": "体育",
                "probabilities": [
                    {"category": "体育", "probability": 0.95},
                    {"category": "娱乐", "probability": 0.02}
                ],
                "content_preview": "今天的足球比赛非常精彩..."
            }
        }


class BatchClassifyRequest(BaseModel):
    """批量分类请求"""
    contents: List[str] = Field(..., description="新闻文本列表", min_length=1, max_length=100)

    class Config:
        json_schema_extra = {
            "example": {
                "contents": [
                    "足球比赛精彩纷呈",
                    "股市今日大涨",
                    "新款手机发布"
                ]
            }
        }


class BatchClassifyResponse(BaseModel):
    """批量分类响应"""
    total: int = Field(..., description="处理总数")
    results: List[NewsClassifyResponse] = Field(..., description="分类结果列表")


class NewsItem(BaseModel):
    """新闻项"""
    id: str = Field(..., description="新闻ID")
    label: str = Field(..., description="新闻类别")
    content: str = Field(..., description="新闻内容")
    timestamp: str = Field(..., description="时间戳")
    source: Optional[str] = Field(None, description="数据来源")


class ClassifiedNews(NewsItem):
    """分类后的新闻"""
    predicted_label: str = Field(..., description="预测类别")
    confidence: float = Field(..., description="置信度")
    is_correct: Optional[bool] = Field(None, description="预测是否正确")
    process_time: str = Field(..., description="处理时间")


class StatisticsResponse(BaseModel):
    """统计响应"""
    code: int = Field(0, description="状态码")
    data: dict = Field(..., description="统计数据")


class CategoryStats(BaseModel):
    """类别统计"""
    category: str = Field(..., description="类别名称")
    count: int = Field(..., description="数量")
    percentage: Optional[float] = Field(None, description="百分比")
    accuracy: Optional[float] = Field(None, description="准确率")
