#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
完整模式启动脚本 - 新闻分类大数据可视化平台

满足大数据课程实践要求：
- Spark MLlib 模型训练
- Flink 实时流处理
- HBase + Hive 存储
- Kafka 消息队列
- FastAPI + WebSocket + ECharts 可视化

使用方式:
  python start_bigdata_pipeline.py --mode full       # 完整模式（所有组件）
  python start_bigdata_pipeline.py --mode spark      # 只训练Spark模型
  python start_bigdata_pipeline.py --mode flink      # 只启动Flink流处理
  python start_bigdata_pipeline.py --mode api        # 只启动API服务
  python start_bigdata_pipeline.py --check           # 检查所有组件状态
"""
import os
import sys
import time
import signal
import argparse
import subprocess
import threading

project_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, project_root)


def cleanup_spark_signal_handlers():
    """
    清理 PySpark 的信号处理器

    当 Spark Context 关闭后，需要清理其注册的信号处理器，
    避免与后续启动的服务（如 uvicorn）冲突
    """
    try:
        # 重置 SIGINT (Ctrl+C) 和 SIGTERM 信号处理器
        signal.signal(signal.SIGINT, signal.default_int_handler)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        print("✓ 已清理 Spark 信号处理器")
    except Exception as e:
        print(f"⚠ 清理信号处理器时出错: {e}")


def print_banner():
    """打印横幅"""
    print("\n" + "=" * 70)
    print("   新闻分类大数据可视化平台 - 完整版")
    print("   基于 Spark MLlib + Flink + HBase + Hive + Kafka")
    print("=" * 70)


def check_dependencies():
    """检查依赖"""
    print("\n[检查] Python依赖...")
    required = {
        'fastapi': 'FastAPI Web框架',
        'uvicorn': 'ASGI服务器',
        'pandas': '数据处理',
        'numpy': '数值计算',
        'sklearn': '机器学习工具',
    }

    optional = {
        'pyspark': 'Spark MLlib (spark_ml模块)',
        'pyflink': 'Flink流处理',
        'kafka': 'Kafka客户端',
        'happybase': 'HBase客户端',
        'pyhive': 'Hive客户端',
        'torch': 'PyTorch (备用模型)',
    }

    missing_required = []
    missing_optional = []

    for pkg, desc in required.items():
        try:
            __import__(pkg)
            print(f"  ✓ {pkg}: {desc}")
        except ImportError:
            print(f"  ✗ {pkg}: {desc} [缺失]")
            missing_required.append(pkg)

    print("\n[检查] 可选依赖...")
    for pkg, desc in optional.items():
        try:
            __import__(pkg)
            print(f"  ✓ {pkg}: {desc}")
        except ImportError:
            print(f"  ○ {pkg}: {desc} [未安装]")
            missing_optional.append(pkg)

    if missing_required:
        print(f"\n[错误] 缺少必要依赖: {', '.join(missing_required)}")
        print("请运行: pip install -r requirements.txt")
        return False

    return True


def check_services():
    """检查外部服务状态"""
    print("\n[检查] 外部服务...")

    services = {
        'Kafka': ('localhost', 29092),
        'HBase Thrift': ('localhost', 9090),
        'Hive Server2': ('localhost', 10000),
    }

    import socket
    for name, (host, port) in services.items():
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(2)
        result = sock.connect_ex((host, port))
        sock.close()

        if result == 0:
            print(f"  ✓ {name}: {host}:{port} [运行中]")
        else:
            print(f"  ○ {name}: {host}:{port} [未启动]")


def check_data():
    """检查数据文件"""
    print("\n[检查] 数据文件...")
    from config.model_config import ModelConfig

    files = {
        '原始数据': ModelConfig.RAW_TRAIN_FILE,
        '训练集': os.path.join(project_root, 'data', 'processed', 'train.csv'),
        '验证集': os.path.join(project_root, 'data', 'processed', 'val.csv'),
        '测试集': os.path.join(project_root, 'data', 'processed', 'test.csv'),
    }

    for name, path in files.items():
        if os.path.exists(path):
            size = os.path.getsize(path) / (1024 * 1024)
            print(f"  ✓ {name}: {size:.1f} MB")
        else:
            print(f"  ✗ {name}: 不存在")

    return os.path.exists(ModelConfig.RAW_TRAIN_FILE)


def check_models():
    """检查模型文件"""
    print("\n[检查] 模型文件...")

    # PyTorch 模型
    pytorch_model = os.path.join(project_root, 'ml_model', 'saved_models', 'best_model.pth')
    if os.path.exists(pytorch_model):
        print(f"  ✓ PyTorch模型: 已训练")
    else:
        print(f"  ○ PyTorch模型: 未训练")

    # Spark 模型
    spark_model_dir = os.path.join(project_root, 'ml_model', 'spark_models')
    if os.path.exists(spark_model_dir) and os.listdir(spark_model_dir):
        models = os.listdir(spark_model_dir)
        print(f"  ✓ Spark模型: {', '.join(models)}")
    else:
        print(f"  ○ Spark模型: 未训练")


def prepare_data():
    """准备数据"""
    print("\n[Step 1] 准备数据集...")
    from data_collection.data_loader import DataLoader

    loader = DataLoader()

    # 检查并划分数据（如果已存在会自动跳过）
    stats = loader.split_dataset()

    # 显示统计信息（使用优化后的快速统计，速度很快）
    print(f"  训练集: {stats.get('train', 0):,} 条")
    print(f"  验证集: {stats.get('val', 0):,} 条")
    print(f"  测试集: {stats.get('test', 0):,} 条")


def train_spark_model(algorithm='naive_bayes', use_cv=True, force_retrain=False):
    """训练 Spark MLlib 模型"""
    print("\n[Step 2] 训练 Spark MLlib 模型...")
    print("=" * 60)

    try:
        from spark_ml.spark_trainer import SparkMLTrainer

        # 检查模型是否已存在
        model_name = f"spark_{algorithm}_model"
        model_path = os.path.join(project_root, "ml_model", "spark_models", model_name)

        if os.path.exists(model_path) and not force_retrain:
            print(f"\n✓ 检测到已训练的模型: {model_name}")
            print(f"  路径: {model_path}")
            print("  跳过训练，直接使用现有模型")
            print("  提示: 如需重新训练，请使用 --force-retrain 参数")
            print("=" * 60)
            return True

        trainer = SparkMLTrainer()

        train_path = os.path.join(project_root, "data", "processed", "train.csv")
        val_path = os.path.join(project_root, "data", "processed", "val.csv")

        train_df = trainer.load_data(train_path)
        val_df = trainer.load_data(val_path)

        model, accuracy = trainer.train(
            train_df, val_df,
            algorithm=algorithm,
            use_cross_validation=use_cv
        )

        trainer.save_model(model, model_name)

        # 验证模型保存
        if os.path.exists(model_path):
            print(f"✓ 模型保存成功: {model_path}")
        else:
            print(f"⚠ 警告: 模型保存路径未找到: {model_path}")

        # 重要: 训练完成后立即关闭 Spark，避免占用资源
        trainer.stop()

        # 清理 Spark 的信号处理器，避免与后续服务冲突
        cleanup_spark_signal_handlers()

        print("=" * 60)
        print(f"Spark MLlib 模型训练完成! 准确率: {accuracy*100:.2f}%")
        return True

    except ImportError:
        print("警告: PySpark 未安装，跳过 Spark 模型训练")
        print("请运行: pip install pyspark")
        return False
    except Exception as e:
        print(f"Spark 模型训练失败: {e}")
        import traceback
        traceback.print_exc()
        return False


def train_pytorch_model(epochs=5):
    """训练 PyTorch 模型（备用）"""
    print("\n[Step 2-备用] 训练 PyTorch 模型...")

    try:
        from ml_model.train import ModelTrainer
        trainer = ModelTrainer(model_type='textcnn')
        trainer.train(epochs=epochs)
        print("PyTorch 模型训练完成!")
        return True
    except Exception as e:
        print(f"PyTorch 模型训练失败: {e}")
        return False


def start_flink_processor():
    """启动 Flink 流处理"""
    print("\n[Step 3] 启动 Flink 流处理...")

    try:
        from flink_jobs.flink_stream_processor import FlinkNewsProcessor

        processor = FlinkNewsProcessor()
        processor.run()
    except ImportError:
        print("警告: PyFlink 未安装")
        print("请运行: pip install apache-flink")
    except Exception as e:
        print(f"Flink 启动失败: {e}")


def start_kafka_producer():
    """启动 Kafka 生产者"""
    print("\n启动 Kafka 生产者...")

    try:
        from kafka_module.producer import NewsKafkaProducer

        producer = NewsKafkaProducer()
        producer.start_producing(
            mode='real',
            source='test',
            interval=0.5,
            max_events=None
        )
    except Exception as e:
        print(f"Kafka Producer 启动失败: {e}")


def start_api_server():
    """启动 API 服务"""
    print("\n[Step 4] 启动 API 服务...")
    import uvicorn

    print("  API服务: http://localhost:8000")
    print("  API文档: http://localhost:8000/docs")
    print("  可视化: http://localhost:8000/static/index.html")
    print("\n按 Ctrl+C 停止服务")

    uvicorn.run("api.main:app", host="0.0.0.0", port=8000, reload=False)


def run_full_pipeline(force_retrain=False):
    """运行完整管道"""
    print_banner()

    # 1. 检查
    if not check_dependencies():
        return
    check_services()

    if not check_data():
        print("\n[错误] 原始数据不存在，请将 train_set.csv 放到 data/raw/ 目录")
        return

    # 2. 准备数据
    prepare_data()

    # 3. 训练模型
    spark_success = train_spark_model(algorithm='naive_bayes', use_cv=True,
                                     force_retrain=force_retrain)

    if not spark_success:
        print("\nSpark 模型训练失败，尝试 PyTorch 模型...")
        train_pytorch_model(epochs=5)

    # 4. 启动服务
    print("\n" + "=" * 70)
    print("  完整模式启动")
    print("  - API服务: http://localhost:8000")
    print("  - 在前端点击'启动流处理'开始处理")
    print("=" * 70)

    start_api_server()


def main():
    parser = argparse.ArgumentParser(description='新闻分类大数据平台启动脚本')
    parser.add_argument('--mode', type=str, default='full',
                        choices=['full', 'spark', 'flink', 'api', 'producer'],
                        help='运行模式')
    parser.add_argument('--algorithm', type=str, default='naive_bayes',
                        choices=['naive_bayes', 'logistic_regression', 'random_forest'],
                        help='Spark ML算法')
    parser.add_argument('--check', action='store_true', help='只检查组件状态')
    parser.add_argument('--no-cv', action='store_true', help='不使用交叉验证')
    parser.add_argument('--force-retrain', action='store_true',
                        help='强制重新训练模型（即使已存在）')

    args = parser.parse_args()

    if args.check:
        print_banner()
        check_dependencies()
        check_services()
        check_data()
        check_models()
        return

    if args.mode == 'full':
        run_full_pipeline(force_retrain=args.force_retrain)
    elif args.mode == 'spark':
        print_banner()
        prepare_data()
        train_spark_model(algorithm=args.algorithm, use_cv=not args.no_cv,
                         force_retrain=args.force_retrain)
    elif args.mode == 'flink':
        print_banner()
        start_flink_processor()
    elif args.mode == 'api':
        print_banner()
        start_api_server()
    elif args.mode == 'producer':
        print_banner()
        start_kafka_producer()


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n程序已停止")
