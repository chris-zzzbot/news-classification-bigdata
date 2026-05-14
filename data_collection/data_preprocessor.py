# -*- coding: utf-8 -*-
"""
数据预处理器 - 适配天池新闻分类数据集

天池数据集特点:
- 文本已经过字符级匿名处理，转为空格分隔的数字ID序列
- 不需要分词，只需要解析、填充/截断序列
"""
import os
import pickle
from typing import List, Tuple
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.model_config import ModelConfig


class DataPreprocessor:
    """天池新闻分类数据预处理器"""

    # 特殊Token
    PAD_TOKEN = 0  # 填充

    def __init__(self):
        self.categories = ModelConfig.CATEGORIES
        self.num_classes = ModelConfig.NUM_CLASSES
        self.max_length = ModelConfig.MAX_SEQUENCE_LENGTH
        self.vocab_size = ModelConfig.VOCAB_SIZE

        # 类别映射
        self.category2idx = ModelConfig.CATEGORY_TO_ID
        self.idx2category = ModelConfig.ID_TO_CATEGORY

    def parse_text(self, text: str) -> List[int]:
        """
        解析文本字符串为token ID列表

        Args:
            text: 空格分隔的数字字符串

        Returns:
            token ID列表
        """
        if not text or not isinstance(text, str):
            return []

        try:
            tokens = [int(x) for x in text.strip().split()]
            return tokens
        except ValueError:
            return []

    def pad_sequence(self, sequence: List[int], max_length: int = None) -> List[int]:
        """
        填充或截断序列

        Args:
            sequence: token ID序列
            max_length: 最大长度

        Returns:
            处理后的序列
        """
        if max_length is None:
            max_length = self.max_length

        if len(sequence) >= max_length:
            # 截断
            return sequence[:max_length]
        else:
            # 填充
            return sequence + [self.PAD_TOKEN] * (max_length - len(sequence))

    def text_to_sequence(self, text: str, max_length: int = None) -> List[int]:
        """
        文本转序列 (兼容旧API)

        Args:
            text: 文本内容 (空格分隔的数字)
            max_length: 最大序列长度

        Returns:
            序列ID列表
        """
        tokens = self.parse_text(text)
        return self.pad_sequence(tokens, max_length)

    def label_to_index(self, label) -> int:
        """
        标签转索引

        Args:
            label: 类别名称或ID

        Returns:
            类别索引
        """
        if isinstance(label, int):
            return label
        return self.category2idx.get(label, -1)

    def index_to_label(self, index: int) -> str:
        """
        索引转标签

        Args:
            index: 类别索引

        Returns:
            类别名称
        """
        return self.idx2category.get(index, 'UNK')

    def process_data(self, data: List[Tuple]) -> Tuple[List[List[int]], List[int]]:
        """
        处理整个数据集

        Args:
            data: 原始数据列表，每项为 (label, tokens) 或 (label, text_string)

        Returns:
            (序列列表, 标签列表)
        """
        sequences = []
        labels = []
        total = len(data)

        for i, item in enumerate(data):
            if (i + 1) % 50000 == 0:
                print(f"数据处理进度: {i + 1}/{total}")

            label, content = item

            # 处理标签
            label_idx = self.label_to_index(label)
            if label_idx < 0:
                continue

            # 处理内容
            if isinstance(content, list):
                # 已经是token列表
                tokens = content
            else:
                # 字符串格式，需要解析
                tokens = self.parse_text(str(content))

            if not tokens:
                continue

            # 填充/截断
            seq = self.pad_sequence(tokens)
            sequences.append(seq)
            labels.append(label_idx)

        print(f"处理完成: {len(sequences)} 条数据")
        return sequences, labels

    def process_single(self, text: str) -> List[int]:
        """
        处理单条文本

        Args:
            text: 文本内容

        Returns:
            处理后的序列
        """
        tokens = self.parse_text(text)
        return self.pad_sequence(tokens)

    def get_vocab_info(self) -> dict:
        """获取词汇表信息"""
        return {
            'vocab_size': self.vocab_size,
            'max_length': self.max_length,
            'num_classes': self.num_classes,
            'categories': self.categories,
            'pad_token': self.PAD_TOKEN
        }

    def save_config(self, path: str = None):
        """保存预处理配置"""
        if path is None:
            path = ModelConfig.VOCAB_FILE

        os.makedirs(os.path.dirname(path), exist_ok=True)
        config = self.get_vocab_info()
        with open(path, 'wb') as f:
            pickle.dump(config, f)
        print(f"预处理配置已保存到: {path}")

    def load_config(self, path: str = None):
        """加载预处理配置"""
        if path is None:
            path = ModelConfig.VOCAB_FILE

        if os.path.exists(path):
            with open(path, 'rb') as f:
                config = pickle.load(f)
                self.vocab_size = config.get('vocab_size', self.vocab_size)
                self.max_length = config.get('max_length', self.max_length)
            print(f"预处理配置已加载: {path}")


if __name__ == '__main__':
    from data_loader import DataLoader

    # 测试预处理
    preprocessor = DataPreprocessor()

    # 显示配置
    print("=" * 60)
    print("  预处理配置")
    print("=" * 60)
    info = preprocessor.get_vocab_info()
    for key, value in info.items():
        print(f"  {key}: {value}")

    # 测试解析
    print("\n" + "=" * 60)
    print("  测试解析")
    print("=" * 60)
    test_text = "2967 6758 339 2021 1854 3731 4109"
    tokens = preprocessor.parse_text(test_text)
    print(f"原始文本: {test_text}")
    print(f"解析结果: {tokens}")

    # 测试序列处理
    seq = preprocessor.text_to_sequence(test_text, max_length=10)
    print(f"填充后序列(长度10): {seq}")

    # 测试数据处理
    print("\n" + "=" * 60)
    print("  测试数据处理")
    print("=" * 60)
    loader = DataLoader()

    # 先划分数据
    try:
        loader.split_dataset()
        train_data = loader.load_train_data()
        if train_data:
            # 处理前100条测试
            test_batch = train_data[:100]
            sequences, labels = preprocessor.process_data(test_batch)
            print(f"处理结果: {len(sequences)} 条数据")
            print(f"序列形状示例: {len(sequences[0])}")
            print(f"标签示例: {labels[:5]}")
    except Exception as e:
        print(f"测试数据处理失败: {e}")
