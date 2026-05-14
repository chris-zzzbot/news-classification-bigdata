# -*- coding: utf-8 -*-
"""
分类接口路由
"""
import os
import sys
from typing import List
from fastapi import APIRouter, HTTPException

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from api.schemas.news import (
    NewsClassifyRequest,
    NewsClassifyResponse,
    BatchClassifyRequest,
    BatchClassifyResponse,
    CategoryProbability
)
from ml_model.predict import NewsClassifier, SimpleClassifier
from config.model_config import ModelConfig

router = APIRouter()

# 初始化分类器
try:
    classifier = NewsClassifier()
except Exception as e:
    print(f"深度学习模型加载失败，使用简化分类器: {e}")
    classifier = SimpleClassifier()


@router.post("/single", response_model=NewsClassifyResponse, summary="单条新闻分类")
async def classify_single(request: NewsClassifyRequest):
    """
    对单条新闻进行分类

    - **content**: 新闻文本内容
    - **return_proba**: 是否返回各类别概率(默认False)
    """
    try:
        content = request.content.strip()
        if not content:
            raise HTTPException(status_code=400, detail="新闻内容不能为空")

        # 分类
        predicted_label = classifier.predict(content)

        # 获取概率分布(如果需要)
        probabilities = None
        if request.return_proba:
            proba_list = classifier.predict_proba(content)
            probabilities = [
                CategoryProbability(category=cat, probability=prob)
                for cat, prob in proba_list
            ]

        return NewsClassifyResponse(
            predicted_label=predicted_label,
            probabilities=probabilities,
            content_preview=content[:100] + "..." if len(content) > 100 else content
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/batch", response_model=BatchClassifyResponse, summary="批量新闻分类")
async def classify_batch(request: BatchClassifyRequest):
    """
    批量新闻分类

    - **contents**: 新闻文本列表(最多100条)
    """
    try:
        contents = [c.strip() for c in request.contents if c.strip()]

        if not contents:
            raise HTTPException(status_code=400, detail="新闻内容列表不能为空")

        if len(contents) > 100:
            raise HTTPException(status_code=400, detail="单次最多处理100条新闻")

        # 批量分类
        if hasattr(classifier, 'predict_batch'):
            predicted_labels = classifier.predict_batch(contents)
        else:
            predicted_labels = [classifier.predict(c) for c in contents]

        results = [
            NewsClassifyResponse(
                predicted_label=label,
                content_preview=content[:100] + "..." if len(content) > 100 else content
            )
            for label, content in zip(predicted_labels, contents)
        ]

        return BatchClassifyResponse(
            total=len(results),
            results=results
        )

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/categories", summary="获取所有类别")
async def get_categories():
    """获取所有新闻类别"""
    return {
        "categories": ModelConfig.CATEGORIES,
        "count": len(ModelConfig.CATEGORIES)
    }


@router.post("/top-k", summary="获取Top-K类别")
async def classify_top_k(request: NewsClassifyRequest, k: int = 3):
    """
    获取新闻最可能的Top-K类别

    - **content**: 新闻文本内容
    - **k**: 返回类别数量(默认3)
    """
    try:
        content = request.content.strip()
        if not content:
            raise HTTPException(status_code=400, detail="新闻内容不能为空")

        if hasattr(classifier, 'predict_top_k'):
            top_k = classifier.predict_top_k(content, k)
        else:
            proba_list = classifier.predict_proba(content)
            top_k = proba_list[:k]

        return {
            "top_k": [
                {"category": cat, "probability": prob}
                for cat, prob in top_k
            ],
            "content_preview": content[:100] + "..." if len(content) > 100 else content
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
