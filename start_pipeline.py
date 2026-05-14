#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
一键启动脚本 - 新闻分类大数据可视化平台

适配天池新闻分类数据集:
- 自动划分数据集
- 自动训练模型
- 启动API服务
- 支持多种模式

使用方式:
  python start_pipeline.py --mode simple    # 简化模式(推荐，无需Kafka/Redis)
  python start_pipeline.py --mode kafka     # Kafka模式(需要启动Kafka/Redis)
  python start_pipeline.py --train-only     # 只训练模型
  python start_pipeline.py --prepare-only   # 只准备数据
"""
import os
import sys
import time
import argparse
import subprocess

project_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, project_root)


def print_banner():
    """打印横幅"""
    print("\n" + "=" * 60)
    print("  新闻分类大数据可视化平台")
    print("  基于天池新闻分类数据集 (14分类)")
    print("=" * 60)


def check_dependencies():
    """检查依赖"""
    print("\n[Step 1] 检查依赖...")
    required = ['fastapi', 'uvicorn', 'torch', 'pandas', 'sklearn']
    missing = []

    for pkg in required:
        try:
            __import__(pkg)
        except ImportError:
            missing.append(pkg)

    if missing:
        print(f"  缺少依赖: {', '.join(missing)}")
        print("  请运行: pip install -r requirements.txt")
        return False

    print("  依赖检查通过")
    return True


def check_data():
    """检查数据文件"""
    print("\n[Step 2] 检查数据文件...")
    from config.model_config import ModelConfig

    if not os.path.exists(ModelConfig.RAW_TRAIN_FILE):
        print(f"  原始数据文件不存在: {ModelConfig.RAW_TRAIN_FILE}")
        print("  请将 train_set.csv 放到 data/raw/ 目录")
        return False

    # 获取文件大小
    file_size = os.path.getsize(ModelConfig.RAW_TRAIN_FILE) / (1024 * 1024)
    print(f"  找到数据文件: train_set.csv ({file_size:.1f} MB)")
    return True


def prepare_data():
    """准备数据 - 划分数据集"""
    print("\n[Step 3] 划分数据集...")
    from data_collection.data_loader import DataLoader

    loader = DataLoader()
    stats = loader.split_dataset()
    print(f"  训练集: {stats.get('train', 0)} 条")
    print(f"  验证集: {stats.get('val', 0)} 条")
    print(f"  测试集: {stats.get('test', 0)} 条")
    return True


def check_model():
    """检查模型文件"""
    from config.model_config import ModelConfig
    model_path = os.path.join(ModelConfig.MODEL_DIR, 'best_model.pth')
    return os.path.exists(model_path)


def train_model(epochs=5):
    """训练模型"""
    print("\n[Step 4] 训练模型...")
    print("=" * 60)

    from ml_model.train import ModelTrainer
    trainer = ModelTrainer(model_type='textcnn')
    trainer.train(epochs=epochs)

    print("=" * 60)
    print("  模型训练完成!")


def start_api_server():
    """启动API服务"""
    print("\n[Step 5] 启动API服务...")
    import uvicorn
    print("  API服务: http://localhost:8000")
    print("  API文档: http://localhost:8000/docs")
    print("  可视化: 浏览器打开 visualization/frontend/index.html")
    print("\n" + "=" * 60)
    print("  按 Ctrl+C 停止服务")
    print("=" * 60 + "\n")

    uvicorn.run("api.main:app", host="0.0.0.0", port=8000, reload=False)


def main():
    parser = argparse.ArgumentParser(description='新闻分类平台启动脚本')
    parser.add_argument('--mode', choices=['simple', 'kafka'], default='simple',
                        help='运行模式: simple(简化模式), kafka(Kafka模式)')
    parser.add_argument('--train-only', action='store_true',
                        help='只训练模型，不启动服务')
    parser.add_argument('--prepare-only', action='store_true',
                        help='只准备数据，不训练和启动')
    parser.add_argument('--epochs', type=int, default=5,
                        help='训练轮数 (默认5)')
    parser.add_argument('--force-train', action='store_true',
                        help='强制重新训练模型')

    args = parser.parse_args()

    print_banner()

    # 1. 检查依赖
    if not check_dependencies():
        return

    # 2. 检查数据
    if not check_data():
        return

    # 3. 准备数据
    if not prepare_data():
        return

    if args.prepare_only:
        print("\n数据准备完成!")
        return

    # 4. 训练模型
    if args.force_train or not check_model():
        train_model(epochs=args.epochs)
    else:
        print("\n[Step 4] 检测到已有模型，跳过训练")
        print("  使用 --force-train 强制重新训练")

    if args.train_only:
        print("\n模型训练完成!")
        return

    # 5. 启动服务
    if args.mode == 'simple':
        print("\n" + "=" * 60)
        print("  简化模式启动")
        print("  在前端页面点击'启动流处理'开始处理")
        print("=" * 60)
        start_api_server()
    else:
        # Kafka模式
        print("\n" + "=" * 60)
        print("  Kafka模式启动")
        print("  请确保 Kafka 和 Redis 已启动:")
        print("  docker-compose -f docker-compose.bigdata-stack.yml up -d redis")
        print("=" * 60)

        import threading

        # 启动API服务(后台线程)
        api_thread = threading.Thread(target=start_api_server, daemon=True)
        api_thread.start()
        time.sleep(3)

        # 主线程保持运行
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n程序已停止")


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n程序已停止")
