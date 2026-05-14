# -*- coding: utf-8 -*-
"""
数据加载器 - 适配天池新闻分类数据集

数据流程（符合大数据标准）:
1. 读取原始CSV数据
2. 数据清洗和预处理
3. 划分训练集/验证集/测试集
4. 保存到本地processed目录
5. 上传到HDFS（大数据标准流程）

数据格式:
- Tab分隔的CSV文件
- 列: label (0-13), text (空格分隔的数字ID序列)
- 文本已经过字符级匿名处理
"""
import os
import random
import pandas as pd
from typing import List, Tuple, Generator, Optional
from sklearn.model_selection import train_test_split
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.model_config import ModelConfig
from config.hdfs_config import HDFSConfig
from data_collection.hdfs_utils import upload_to_hdfs, get_hdfs_client


class DataLoader:
    """天池新闻分类数据集加载器"""

    def __init__(self):
        self.categories = ModelConfig.CATEGORIES
        self.num_classes = ModelConfig.NUM_CLASSES
        self.raw_train_file = ModelConfig.RAW_TRAIN_FILE
        self.train_file = ModelConfig.TRAIN_FILE
        self.val_file = ModelConfig.VAL_FILE
        self.test_file = ModelConfig.TEST_FILE
        self.processed_dir = ModelConfig.PROCESSED_DATA_DIR

    def split_dataset(self, force: bool = False, upload_hdfs: bool = True) -> dict:
        """
        将原始数据集划分为训练集、验证集、测试集

        数据流程（符合大数据标准）:
        1. 读取原始CSV → 数据清洗 → 划分数据集
        2. 保存到本地 data/processed/
        3. 上传到HDFS /user/news_classification/processed/ (可选)

        Args:
            force: 是否强制重新划分
            upload_hdfs: 是否上传到HDFS（大数据标准流程）

        Returns:
            划分后的数据统计
        """
        # 检查是否已经划分
        if not force and all(os.path.exists(f) for f in [self.train_file, self.val_file, self.test_file]):
            # 数据集已存在，快速返回统计信息（使用优化后的快速统计）
            return self._get_split_stats()

        print("\n" + "=" * 70)
        print("  数据处理流程（大数据标准）")
        print("=" * 70)

        # Step 1: 读取原始数据
        print(f"\n[Step 1] 读取原始数据: {self.raw_train_file}")
        if not os.path.exists(self.raw_train_file):
            raise FileNotFoundError(f"原始数据文件不存在: {self.raw_train_file}")

        df = pd.read_csv(self.raw_train_file, sep='\t')
        print(f"  原始数据量: {len(df):,} 条")
        print(f"  数据列: {list(df.columns)}")

        # Step 2: 数据清洗（这里数据已经很干净，主要是格式统一）
        print(f"\n[Step 2] 数据清洗...")
        print(f"  ✓ 检查缺失值: {df.isnull().sum().sum()} 个")
        print(f"  ✓ 去重: {len(df) - len(df.drop_duplicates())} 条重复")
        df = df.drop_duplicates()
        print(f"  ✓ 清洗后数据量: {len(df):,} 条")

        # Step 3: 划分数据集
        print(f"\n[Step 3] 划分数据集...")
        # 确保输出目录存在
        os.makedirs(self.processed_dir, exist_ok=True)

        train_ratio = ModelConfig.TRAIN_RATIO
        val_ratio = ModelConfig.VAL_RATIO
        test_ratio = ModelConfig.TEST_RATIO

        # 先分出测试集
        train_val_df, test_df = train_test_split(
            df, test_size=test_ratio, random_state=42, stratify=df['label']
        )

        # 再从剩余数据中分出验证集
        val_size = val_ratio / (train_ratio + val_ratio)
        train_df, val_df = train_test_split(
            train_val_df, test_size=val_size, random_state=42, stratify=train_val_df['label']
        )

        print(f"  ✓ 训练集: {len(train_df):,} 条 ({train_ratio*100:.0f}%)")
        print(f"  ✓ 验证集: {len(val_df):,} 条 ({val_ratio*100:.0f}%)")
        print(f"  ✓ 测试集: {len(test_df):,} 条 ({test_ratio*100:.0f}%)")

        # Step 4: 保存到本地
        print(f"\n[Step 4] 保存到本地...")
        train_df.to_csv(self.train_file, sep='\t', index=False)
        val_df.to_csv(self.val_file, sep='\t', index=False)
        test_df.to_csv(self.test_file, sep='\t', index=False)

        train_size = os.path.getsize(self.train_file) / (1024*1024)
        val_size = os.path.getsize(self.val_file) / (1024*1024)
        test_size = os.path.getsize(self.test_file) / (1024*1024)

        print(f"  ✓ {self.train_file} ({train_size:.2f} MB)")
        print(f"  ✓ {self.val_file} ({val_size:.2f} MB)")
        print(f"  ✓ {self.test_file} ({test_size:.2f} MB)")

        # Step 5: 上传到HDFS（大数据标准流程）
        if upload_hdfs:
            print(f"\n[Step 5] 上传到HDFS（大数据标准流程）...")
            print(f"  目标: {HDFSConfig.NAMENODE_URL}{HDFSConfig.HDFS_PROCESSED_DIR}/")

            try:
                # 创建HDFS目录
                hdfs_client = get_hdfs_client()
                hdfs_client.mkdir(HDFSConfig.HDFS_BASE_DIR)
                hdfs_client.mkdir(HDFSConfig.HDFS_PROCESSED_DIR)

                # 上传清洗后的数据到HDFS
                upload_to_hdfs(self.train_file, HDFSConfig.HDFS_TRAIN_DATA)
                upload_to_hdfs(self.val_file, HDFSConfig.HDFS_VAL_DATA)
                upload_to_hdfs(self.test_file, HDFSConfig.HDFS_TEST_DATA)

                print(f"\n  ✓ 数据已上传到HDFS:")
                print(f"    - {HDFSConfig.HDFS_TRAIN_DATA}")
                print(f"    - {HDFSConfig.HDFS_VAL_DATA}")
                print(f"    - {HDFSConfig.HDFS_TEST_DATA}")

            except Exception as e:
                print(f"\n  ⚠ HDFS上传跳过: {e}")
                print(f"  说明: 如果没有HDFS环境，Spark会直接读取本地文件")
                print(f"  提示: 安装HDFS后，可手动上传:")
                print(f"    hdfs dfs -mkdir -p {HDFSConfig.HDFS_PROCESSED_DIR}")
                print(f"    hdfs dfs -put {self.train_file} {HDFSConfig.HDFS_TRAIN_DATA}")
                print(f"    hdfs dfs -put {self.val_file} {HDFSConfig.HDFS_VAL_DATA}")
                print(f"    hdfs dfs -put {self.test_file} {HDFSConfig.HDFS_TEST_DATA}")

        print("\n" + "=" * 70)
        print("  数据处理完成!")
        print("=" * 70)

        return {
            'train': len(train_df),
            'val': len(val_df),
            'test': len(test_df)
        }

    def _get_split_stats(self) -> dict:
        """获取已划分数据集的统计信息（带缓存优化）"""
        import json

        # 缓存文件路径
        cache_file = os.path.join(self.processed_dir, '.stats_cache.json')

        # 检查缓存是否有效
        cache_valid = False
        if os.path.exists(cache_file):
            try:
                with open(cache_file, 'r') as f:
                    cache = json.load(f)

                # 验证缓存：检查文件修改时间是否变化
                cache_valid = True
                for name in ['train', 'val', 'test']:
                    file_path = getattr(self, f'{name}_file')
                    if os.path.exists(file_path):
                        file_mtime = os.path.getmtime(file_path)
                        if cache.get(f'{name}_mtime') != file_mtime:
                            cache_valid = False
                            break
                    else:
                        cache_valid = False
                        break

                # 如果缓存有效，直接返回
                if cache_valid:
                    return {
                        'train': cache.get('train', 0),
                        'val': cache.get('val', 0),
                        'test': cache.get('test', 0)
                    }
            except:
                cache_valid = False

        # 缓存无效，重新统计
        stats = {}
        cache_data = {}

        import subprocess

        for name, path in [('train', self.train_file), ('val', self.val_file), ('test', self.test_file)]:
            if os.path.exists(path):
                try:
                    # 尝试使用 wc -l 命令（Linux/Mac）
                    result = subprocess.run(['wc', '-l', path], capture_output=True, text=True, timeout=10)
                    if result.returncode == 0:
                        line_count = int(result.stdout.split()[0])
                        stats[name] = line_count - 1  # 减去header
                    else:
                        # 回退方案：使用 sum 快速计数（不读取内容，只计数）
                        with open(path, 'rb') as f:
                            stats[name] = sum(1 for _ in f) - 1
                except (FileNotFoundError, subprocess.TimeoutExpired):
                    # Windows 或 wc 命令不可用，使用快速计数
                    with open(path, 'rb') as f:
                        stats[name] = sum(1 for _ in f) - 1

                # 记录文件修改时间
                cache_data[f'{name}_mtime'] = os.path.getmtime(path)
                cache_data[name] = stats[name]
            else:
                stats[name] = 0
                cache_data[name] = 0

        # 保存缓存
        try:
            with open(cache_file, 'w') as f:
                json.dump(cache_data, f)
        except:
            pass  # 缓存保存失败不影响功能

        return stats

    def load_file(self, file_path: str) -> List[Tuple[int, List[int]]]:
        """
        加载数据文件

        Args:
            file_path: 数据文件路径

        Returns:
            List of (label_id, token_ids) tuples
        """
        data = []
        if not os.path.exists(file_path):
            print(f"文件不存在: {file_path}")
            return data

        df = pd.read_csv(file_path, sep='\t')
        for _, row in df.iterrows():
            label = int(row['label'])
            # 文本已经是空格分隔的数字ID
            text = row['text']
            if isinstance(text, str):
                token_ids = [int(x) for x in text.split()]
            else:
                token_ids = []
            data.append((label, token_ids))

        return data

    def load_file_raw(self, file_path: str) -> List[Tuple[str, str]]:
        """
        加载数据文件(原始格式，用于兼容旧代码)

        Args:
            file_path: 数据文件路径

        Returns:
            List of (label_name, text_string) tuples
        """
        data = []
        if not os.path.exists(file_path):
            print(f"文件不存在: {file_path}")
            return data

        df = pd.read_csv(file_path, sep='\t')
        for _, row in df.iterrows():
            label_id = int(row['label'])
            label_name = ModelConfig.ID_TO_CATEGORY.get(label_id, str(label_id))
            text = str(row['text'])
            data.append((label_name, text))

        return data

    def load_train_data(self) -> List[Tuple[int, List[int]]]:
        """加载训练数据"""
        return self.load_file(self.train_file)

    def load_val_data(self) -> List[Tuple[int, List[int]]]:
        """加载验证数据"""
        return self.load_file(self.val_file)

    def load_test_data(self) -> List[Tuple[int, List[int]]]:
        """加载测试数据"""
        return self.load_file(self.test_file)

    def load_all_data(self) -> dict:
        """加载所有数据"""
        return {
            'train': self.load_train_data(),
            'val': self.load_val_data(),
            'test': self.load_test_data()
        }

    def stream_data(self, file_path: str = None, shuffle: bool = True,
                    source: str = 'test') -> Generator:
        """
        流式读取数据 (用于Kafka生产者模拟)

        Args:
            file_path: 数据文件路径 (如果指定)
            shuffle: 是否随机打乱
            source: 数据源 ('train', 'val', 'test')

        Yields:
            (label_name, text_string) tuple
        """
        if file_path is None:
            if source == 'train':
                file_path = self.train_file
            elif source == 'val':
                file_path = self.val_file
            else:
                file_path = self.test_file

        data = self.load_file_raw(file_path)
        if shuffle:
            random.shuffle(data)

        for item in data:
            yield item

    def get_category_stats(self, data: List = None, file_path: str = None) -> dict:
        """
        统计各类别数据量

        Args:
            data: 数据列表 (可选)
            file_path: 数据文件路径 (可选)

        Returns:
            各类别数量统计
        """
        stats = {cat: 0 for cat in self.categories}

        if file_path and os.path.exists(file_path):
            df = pd.read_csv(file_path, sep='\t')
            for label_id in df['label']:
                cat = ModelConfig.ID_TO_CATEGORY.get(label_id)
                if cat in stats:
                    stats[cat] += 1
        elif data:
            for item in data:
                if isinstance(item[0], int):
                    cat = ModelConfig.ID_TO_CATEGORY.get(item[0])
                else:
                    cat = item[0]
                if cat in stats:
                    stats[cat] += 1

        return stats

    def get_sample(self, n: int = 5, source: str = 'test') -> List[Tuple[str, str]]:
        """
        获取样本数据

        Args:
            n: 样本数量
            source: 数据源

        Returns:
            样本列表
        """
        if source == 'train':
            file_path = self.train_file
        elif source == 'val':
            file_path = self.val_file
        else:
            file_path = self.test_file

        data = self.load_file_raw(file_path)
        if len(data) > n:
            return random.sample(data, n)
        return data


def prepare_data():
    """准备数据 - 划分数据集"""
    loader = DataLoader()
    loader.split_dataset(force=True)
    return loader


if __name__ == '__main__':
    loader = DataLoader()

    # 划分数据集
    print("=" * 60)
    print("  数据集划分")
    print("=" * 60)
    loader.split_dataset()

    # 测试加载数据
    print("\n" + "=" * 60)
    print("  加载训练数据")
    print("=" * 60)
    train_data = loader.load_train_data()
    print(f"训练集数量: {len(train_data)}")

    if train_data:
        # 显示前3条数据
        print("\n前3条数据示例:")
        for i, (label, tokens) in enumerate(train_data[:3]):
            cat = ModelConfig.ID_TO_CATEGORY.get(label)
            print(f"  [{i+1}] 类别: {cat} (ID:{label})")
            print(f"      Token数: {len(tokens)}")
            print(f"      前20个Token: {tokens[:20]}...")

        # 统计各类别
        print("\n各类别数量:")
        stats = loader.get_category_stats(file_path=loader.train_file)
        for cat, count in stats.items():
            print(f"  {cat}: {count}")
