# -*- coding: utf-8 -*-
"""
Flink批处理任务 - 历史数据分析和模型训练数据准备
"""
import json
import os
import sys
from datetime import datetime
from typing import List, Dict

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.model_config import ModelConfig

try:
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment, EnvironmentSettings
    from pyflink.table.expressions import col
    PYFLINK_AVAILABLE = True
except ImportError:
    PYFLINK_AVAILABLE = False


class NewsBatchProcessor:
    """新闻批处理器"""

    def __init__(self):
        self.env = None
        self.table_env = None

    def init_environment(self):
        """初始化批处理环境"""
        if not PYFLINK_AVAILABLE:
            raise ImportError("请先安装PyFlink: pip install apache-flink")

        settings = EnvironmentSettings.in_batch_mode()
        self.table_env = StreamTableEnvironment.create(
            environment_settings=settings
        )
        print("Flink批处理环境已初始化")

    def analyze_category_distribution(self, data_path: str) -> Dict:
        """
        分析类别分布

        Args:
            data_path: 数据文件路径

        Returns:
            类别分布统计
        """
        distribution = {}

        with open(data_path, 'r', encoding='utf-8') as f:
            for line in f:
                parts = line.strip().split('\t', 1)
                if len(parts) == 2:
                    label = parts[0]
                    distribution[label] = distribution.get(label, 0) + 1

        return distribution

    def analyze_text_length(self, data_path: str) -> Dict:
        """
        分析文本长度分布

        Args:
            data_path: 数据文件路径

        Returns:
            文本长度统计
        """
        lengths = []
        category_lengths = {}

        with open(data_path, 'r', encoding='utf-8') as f:
            for line in f:
                parts = line.strip().split('\t', 1)
                if len(parts) == 2:
                    label, content = parts
                    length = len(content)
                    lengths.append(length)

                    if label not in category_lengths:
                        category_lengths[label] = []
                    category_lengths[label].append(length)

        # 计算统计信息
        stats = {
            'total_count': len(lengths),
            'avg_length': sum(lengths) / len(lengths) if lengths else 0,
            'max_length': max(lengths) if lengths else 0,
            'min_length': min(lengths) if lengths else 0,
            'category_avg_length': {
                cat: sum(lens) / len(lens) if lens else 0
                for cat, lens in category_lengths.items()
            }
        }

        return stats

    def prepare_training_data(self, input_path: str, output_dir: str):
        """
        准备训练数据

        Args:
            input_path: 输入数据路径
            output_dir: 输出目录
        """
        os.makedirs(output_dir, exist_ok=True)

        # 按类别分割数据
        category_data = {}

        with open(input_path, 'r', encoding='utf-8') as f:
            for line in f:
                parts = line.strip().split('\t', 1)
                if len(parts) == 2:
                    label, content = parts
                    if label not in category_data:
                        category_data[label] = []
                    category_data[label].append(content)

        # 保存各类别数据
        for category, contents in category_data.items():
            output_file = os.path.join(output_dir, f'{category}.txt')
            with open(output_file, 'w', encoding='utf-8') as f:
                for content in contents:
                    f.write(content + '\n')
            print(f"已保存 {category}: {len(contents)} 条")

    def generate_statistics_report(self, data_path: str) -> Dict:
        """
        生成统计报告

        Args:
            data_path: 数据文件路径

        Returns:
            统计报告
        """
        distribution = self.analyze_category_distribution(data_path)
        text_stats = self.analyze_text_length(data_path)

        report = {
            'generated_time': datetime.now().isoformat(),
            'data_source': data_path,
            'category_distribution': distribution,
            'text_statistics': text_stats
        }

        return report

    def export_to_hive_format(self, input_path: str, output_path: str):
        """
        导出为Hive可导入格式

        Args:
            input_path: 输入数据路径
            output_path: 输出路径
        """
        with open(input_path, 'r', encoding='utf-8') as infile, \
             open(output_path, 'w', encoding='utf-8') as outfile:

            for idx, line in enumerate(infile):
                parts = line.strip().split('\t', 1)
                if len(parts) == 2:
                    label, content = parts
                    # Hive格式: id, label, content, create_time
                    record = f"{idx}\t{label}\t{content}\t{datetime.now().isoformat()}\n"
                    outfile.write(record)

        print(f"已导出Hive格式数据到: {output_path}")


if __name__ == '__main__':
    processor = NewsBatchProcessor()

    # 测试分析功能(使用配置中的训练数据路径)
    train_file = ModelConfig.TRAIN_FILE

    if os.path.exists(train_file):
        print("分析类别分布...")
        distribution = processor.analyze_category_distribution(train_file)
        for cat, count in sorted(distribution.items(), key=lambda x: x[1], reverse=True):
            print(f"  {cat}: {count}")

        print("\n分析文本长度...")
        stats = processor.analyze_text_length(train_file)
        print(f"  平均长度: {stats['avg_length']:.0f}")
        print(f"  最大长度: {stats['max_length']}")
        print(f"  最小长度: {stats['min_length']}")
    else:
        print(f"训练数据文件不存在: {train_file}")
        print("请先将数据集放到 data/raw/ 目录下")
