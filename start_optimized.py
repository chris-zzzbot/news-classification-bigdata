#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
优化的启动脚本 - 支持灵活的存储配置

使用示例:
  # 开发模式（只用 Redis，最快）
  python start_optimized.py --profile dev

  # 演示模式（Redis + HBase，适合展示）
  python start_optimized.py --profile demo

  # 生产模式（全部启用 + 优化，适合大数据量）
  python start_optimized.py --profile production

  # 自定义模式
  python start_optimized.py --enable-hbase --enable-hive --batch-size 200

  # 轻量模式（只保存 5% 到 Hive，避免卡顿）
  python start_optimized.py --profile light
"""
import os
import sys
import argparse

project_root = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, project_root)


def print_banner():
    """打印横幅"""
    print("\n" + "=" * 70)
    print("   新闻分类大数据可视化平台 - 优化启动")
    print("   支持灵活的存储配置，避免性能瓶颈")
    print("=" * 70)


def apply_profile(profile: str):
    """应用预定义配置方案"""
    from config.storage_config import StorageProfiles

    profiles = {
        'dev': StorageProfiles.development(),
        'demo': StorageProfiles.demo(),
        'production': StorageProfiles.production(),
        'light': StorageProfiles.light()
    }

    if profile not in profiles:
        print(f"错误: 未知的配置方案 '{profile}'")
        print(f"可用方案: {', '.join(profiles.keys())}")
        return False

    config = profiles[profile]
    print(f"\n应用配置方案: {profile}")
    print("-" * 50)

    # 保存当前配置方案名称（供 API 使用）
    os.environ['STORAGE_PROFILE'] = profile

    # 设置环境变量
    for key, value in config.items():
        os.environ[key] = str(value).lower() if isinstance(value, bool) else str(value)
        print(f"  {key} = {value}")

    print("-" * 50)
    return True


def apply_custom_config(args):
    """应用自定义配置"""
    print("\n应用自定义配置:")
    print("-" * 50)

    # 启用/禁用存储
    os.environ['ENABLE_REDIS'] = 'true'  # Redis 始终启用
    os.environ['ENABLE_HBASE'] = 'true' if args.enable_hbase else 'false'
    os.environ['ENABLE_HIVE'] = 'true' if args.enable_hive else 'false'

    # 批量配置
    if args.batch_size:
        os.environ['BATCH_SIZE'] = str(args.batch_size)
    if args.hive_sample_rate is not None:
        os.environ['HIVE_SAMPLE_RATE'] = str(args.hive_sample_rate)

    # 打印配置
    print(f"  Redis:      启用")
    print(f"  HBase:      {'启用' if args.enable_hbase else '禁用'}")
    print(f"  Hive:       {'启用' if args.enable_hive else '禁用'}")
    if args.batch_size:
        print(f"  批量大小:   {args.batch_size}")
    if args.hive_sample_rate is not None:
        print(f"  Hive采样率: {args.hive_sample_rate*100:.0f}%")

    print("-" * 50)


def start_api_with_config():
    """启动 API 服务（带配置）"""
    print("\n[启动] FastAPI 服务器...")
    print("  访问地址: http://localhost:8000")
    print("  API 文档: http://localhost:8000/docs")
    print("  前端界面: http://localhost:8000/static/index.html")
    print("\n提示: 在前端界面中点击'启动流处理'开始处理数据\n")

    try:
        import uvicorn
        uvicorn.run(
            "api.main:app",
            host="0.0.0.0",
            port=8000,
            reload=False,
            log_level="info"
        )
    except ImportError:
        print("错误: uvicorn 未安装")
        print("请运行: pip install uvicorn")
    except KeyboardInterrupt:
        print("\n\n服务已停止")


def show_storage_summary():
    """显示存储配置摘要"""
    from config.storage_config import StorageConfig
    print(StorageConfig.get_summary())


def main():
    parser = argparse.ArgumentParser(
        description='优化的新闻分类大数据平台启动脚本',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
配置方案说明:
  dev        - 开发模式: 只用 Redis，最快，适合开发调试
  demo       - 演示模式: Redis + HBase，适合课程展示
  production - 生产模式: 全部启用 + 优化，适合大数据量
  light      - 轻量模式: 只保存 5%% 到存储，避免卡顿

性能优化建议:
  1. 数据量小（<1000条/分钟）: 使用 demo 模式
  2. 数据量中（1000-5000条/分钟）: 使用 light 模式
  3. 数据量大（>5000条/分钟）: 使用 production 模式 + 采样
  4. 开发调试: 使用 dev 模式

示例:
  python start_optimized.py --profile demo
  python start_optimized.py --enable-hbase --batch-size 100
        """
    )

    # 配置方案
    parser.add_argument(
        '--profile',
        type=str,
        choices=['dev', 'demo', 'production', 'light'],
        help='使用预定义配置方案'
    )

    # 自定义配置
    parser.add_argument('--enable-hbase', action='store_true', help='启用 HBase 存储')
    parser.add_argument('--enable-hive', action='store_true', help='启用 Hive 存储')
    parser.add_argument('--batch-size', type=int, help='批量写入大小（条数）')
    parser.add_argument('--hive-sample-rate', type=float, help='Hive 采样率 (0.0-1.0)')

    # 其他选项
    parser.add_argument('--show-config', action='store_true', help='显示当前配置并退出')
    parser.add_argument('--check', action='store_true', help='检查服务状态')

    args = parser.parse_args()

    print_banner()

    # 应用配置
    if args.profile:
        if not apply_profile(args.profile):
            return
    elif args.enable_hbase or args.enable_hive or args.batch_size or args.hive_sample_rate is not None:
        apply_custom_config(args)
    else:
        # 默认使用开发模式
        print("\n未指定配置，使用默认开发模式 (dev)")
        apply_profile('dev')

    # 显示配置摘要
    if args.show_config:
        show_storage_summary()
        return

    # 检查服务
    if args.check:
        from start_bigdata_pipeline import check_services, check_data
        check_services()
        check_data()
        return

    # 显示配置摘要
    show_storage_summary()

    # 启动服务
    start_api_with_config()


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n程序已停止")
