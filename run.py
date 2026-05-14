#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
快速启动脚本 - 本地运行（不需要Docker）
直接运行此脚本启动API服务和实时流处理
"""
import os
import sys
import subprocess

# 添加项目根目录到路径
project_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, project_root)


def check_dependencies():
    """检查依赖"""
    required = ['fastapi', 'uvicorn', 'torch', 'jieba']
    missing = []

    for pkg in required:
        try:
            __import__(pkg)
        except ImportError:
            missing.append(pkg)

    if missing:
        print(f"缺少依赖: {', '.join(missing)}")
        print("请运行: pip install -r requirements.txt")
        return False

    return True


def check_data():
    """检查数据文件"""
    from config.model_config import ModelConfig

    data_files = [
        ModelConfig.TRAIN_FILE,
        ModelConfig.VAL_FILE,
        ModelConfig.TEST_FILE
    ]

    for f in data_files:
        if not os.path.exists(f):
            print(f"数据文件不存在: {f}")
            return False

    print("数据文件检查通过")
    return True


def main():
    print("=" * 60)
    print("    新闻分类大数据可视化平台 - 快速启动")
    print("=" * 60)

    # 检查依赖
    if not check_dependencies():
        return

    # 检查数据
    if not check_data():
        print("\n请将数据集放到 data/raw/ 目录下:")
        print("  - cnews.train.txt")
        print("  - cnews.val.txt")
        print("  - cnews.test.txt")
        return

    print("\n启动API服务...")
    print("API地址: http://localhost:8000")
    print("API文档: http://localhost:8000/docs")
    print("\n可视化大屏: 用浏览器打开 visualization/frontend/index.html")
    print("\n按 Ctrl+C 停止服务\n")

    # 启动uvicorn
    import uvicorn
    uvicorn.run(
        "api.main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )


if __name__ == '__main__':
    main()
