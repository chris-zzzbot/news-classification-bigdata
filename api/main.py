# -*- coding: utf-8 -*-
"""
FastAPI主程序 - 新闻分类API服务
"""
import os
import sys
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from api.routes import classification, statistics, realtime

# 创建FastAPI应用
app = FastAPI(
    title="新闻分类大数据平台 API",
    description="基于机器学习的新闻分类系统API接口",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# CORS配置
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # 生产环境应限制具体域名
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# 注册路由
app.include_router(classification.router, prefix="/api/classify", tags=["分类"])
app.include_router(statistics.router, prefix="/api/stats", tags=["统计"])
app.include_router(realtime.router, prefix="/api/realtime", tags=["实时数据"])

# 静态文件服务(可视化大屏)
visualization_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'visualization', 'frontend')
if os.path.exists(visualization_path):
    app.mount("/static", StaticFiles(directory=visualization_path), name="static")


@app.get("/", tags=["根路径"])
async def root():
    """API根路径"""
    return {
        "message": "新闻分类大数据平台 API",
        "version": "1.0.0",
        "docs": "/docs",
        "endpoints": {
            "classify": "/api/classify",
            "statistics": "/api/stats",
            "realtime": "/api/realtime"
        }
    }


@app.get("/health", tags=["健康检查"])
async def health_check():
    """健康检查"""
    return {"status": "healthy"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, reload=True)
