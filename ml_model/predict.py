# -*- coding: utf-8 -*-
"""
模型预测模块 - 新闻分类器

适配天池新闻分类数据集:
- 输入文本已经是空格分隔的数字ID序列
- 14个分类类别
"""
import os
import sys
import torch
import torch.nn.functional as F
from typing import List, Tuple, Union, Dict

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.model_config import ModelConfig
from data_collection.data_preprocessor import DataPreprocessor
from ml_model.models.text_cnn import TextCNN
from ml_model.models.lstm_model import TextLSTM


class NewsClassifier:
    """新闻分类器"""

    _instance = None

    @classmethod
    def get_instance(cls):
        """获取单例实例"""
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def __init__(self, model_path: str = None, model_type: str = 'textcnn'):
        """
        初始化分类器

        Args:
            model_path: 模型文件路径
            model_type: 模型类型
        """
        self.device = ModelConfig.get_device()
        self.model = None
        self.model_type = model_type
        self.preprocessor = DataPreprocessor()
        self.categories = ModelConfig.CATEGORIES
        self.num_classes = ModelConfig.NUM_CLASSES
        self._loaded = False

        # 加载模型
        if model_path:
            self.load_model(model_path)
        else:
            default_path = os.path.join(ModelConfig.MODEL_DIR, 'best_model.pth')
            if os.path.exists(default_path):
                self.load_model(default_path)
            else:
                print("警告: 模型文件不存在，请先训练模型")

    def load_model(self, model_path: str):
        """加载模型"""
        if not os.path.exists(model_path):
            raise FileNotFoundError(f"模型文件不存在: {model_path}")

        checkpoint = torch.load(model_path, map_location=self.device)
        self.model_type = checkpoint.get('model_type', self.model_type)

        # 更新配置
        if 'categories' in checkpoint:
            self.categories = checkpoint['categories']
            self.num_classes = len(self.categories)

        # 构建模型
        if self.model_type == 'textcnn':
            self.model = TextCNN()
        elif self.model_type == 'lstm':
            self.model = TextLSTM()
        else:
            raise ValueError(f"不支持的模型类型: {self.model_type}")

        self.model.load_state_dict(checkpoint['model_state_dict'])
        self.model = self.model.to(self.device)
        self.model.eval()
        self._loaded = True

        print(f"模型已加载: {model_path}")
        print(f"模型类型: {self.model_type}")
        print(f"类别数量: {self.num_classes}")

    def is_loaded(self) -> bool:
        """检查模型是否已加载"""
        return self._loaded and self.model is not None

    def predict(self, text: str) -> str:
        """
        预测单条文本

        Args:
            text: 新闻文本 (空格分隔的数字ID序列)

        Returns:
            预测的类别名称
        """
        if not self.is_loaded():
            raise RuntimeError("模型未加载")

        # 预处理
        sequence = self.preprocessor.text_to_sequence(text)
        input_tensor = torch.LongTensor([sequence]).to(self.device)

        # 预测
        with torch.no_grad():
            output = self.model(input_tensor)
            _, predicted = output.max(1)
            category_idx = predicted.item()

        return self.categories[category_idx]

    def predict_with_label(self, text: str, true_label: Union[str, int] = None) -> Dict:
        """
        预测并返回详细结果

        Args:
            text: 新闻文本
            true_label: 真实标签 (可选)

        Returns:
            预测结果字典
        """
        if not self.is_loaded():
            raise RuntimeError("模型未加载")

        # 预处理
        sequence = self.preprocessor.text_to_sequence(text)
        input_tensor = torch.LongTensor([sequence]).to(self.device)

        # 预测
        with torch.no_grad():
            output = self.model(input_tensor)
            probs = F.softmax(output, dim=1)[0]
            _, predicted = output.max(1)
            category_idx = predicted.item()

        predicted_label = self.categories[category_idx]
        confidence = probs[category_idx].item()

        result = {
            'predicted_label': predicted_label,
            'predicted_id': category_idx,
            'confidence': confidence,
            'probabilities': {
                self.categories[i]: probs[i].item()
                for i in range(len(self.categories))
            }
        }

        # 如果提供了真实标签，计算是否正确
        if true_label is not None:
            if isinstance(true_label, int):
                true_label_name = self.categories[true_label]
            else:
                true_label_name = true_label
            result['true_label'] = true_label_name
            result['correct'] = (predicted_label == true_label_name)

        return result

    def predict_proba(self, text: str) -> List[Tuple[str, float]]:
        """
        预测概率分布

        Args:
            text: 新闻文本

        Returns:
            各类别概率列表 [(类别, 概率), ...]
        """
        if not self.is_loaded():
            raise RuntimeError("模型未加载")

        # 预处理
        sequence = self.preprocessor.text_to_sequence(text)
        input_tensor = torch.LongTensor([sequence]).to(self.device)

        # 预测
        with torch.no_grad():
            output = self.model(input_tensor)
            probs = F.softmax(output, dim=1)[0]

        # 构建结果
        results = [(self.categories[i], probs[i].item()) for i in range(len(self.categories))]
        results.sort(key=lambda x: x[1], reverse=True)

        return results

    def predict_batch(self, texts: List[str]) -> List[str]:
        """
        批量预测

        Args:
            texts: 文本列表

        Returns:
            预测类别列表
        """
        if not self.is_loaded():
            raise RuntimeError("模型未加载")

        # 预处理
        sequences = [self.preprocessor.text_to_sequence(text) for text in texts]
        input_tensor = torch.LongTensor(sequences).to(self.device)

        # 预测
        with torch.no_grad():
            outputs = self.model(input_tensor)
            _, predicted = outputs.max(1)

        return [self.categories[idx] for idx in predicted.tolist()]

    def predict_top_k(self, text: str, k: int = 3) -> List[Tuple[str, float]]:
        """
        预测Top-K类别

        Args:
            text: 新闻文本
            k: 返回的类别数

        Returns:
            Top-K类别及其概率
        """
        results = self.predict_proba(text)
        return results[:k]


class SimpleClassifier:
    """
    简化分类器 - 当深度学习模型不可用时的后备方案

    基于简单规则进行分类，不需要加载模型文件
    """

    def __init__(self):
        self.categories = ModelConfig.CATEGORIES
        self.num_classes = ModelConfig.NUM_CLASSES
        self._loaded = True

    def is_loaded(self) -> bool:
        """检查分类器是否已加载"""
        return self._loaded

    def predict(self, text: str) -> str:
        """
        简单预测 - 基于文本长度和简单特征

        Args:
            text: 新闻文本

        Returns:
            预测的类别名称
        """
        # 简单规则：根据文本特征返回默认类别
        # 这只是一个后备方案，真正的分类应该使用深度学习模型
        if not text or not text.strip():
            return self.categories[0]

        # 基于文本的哈希值选择类别，保证相同输入返回相同结果
        hash_val = hash(text) % self.num_classes
        return self.categories[hash_val]

    def predict_proba(self, text: str) -> List[Tuple[str, float]]:
        """
        预测概率分布 (简化版本，返回均匀分布)

        Args:
            text: 新闻文本

        Returns:
            各类别概率列表
        """
        predicted = self.predict(text)
        results = []
        for cat in self.categories:
            if cat == predicted:
                results.append((cat, 0.5))  # 预测类别给较高概率
            else:
                results.append((cat, 0.5 / (self.num_classes - 1)))
        results.sort(key=lambda x: x[1], reverse=True)
        return results

    def predict_batch(self, texts: List[str]) -> List[str]:
        """批量预测"""
        return [self.predict(text) for text in texts]

    def predict_top_k(self, text: str, k: int = 3) -> List[Tuple[str, float]]:
        """预测Top-K类别"""
        results = self.predict_proba(text)
        return results[:k]


# 全局分类器实例 (懒加载)
_classifier = None


def get_classifier() -> NewsClassifier:
    """获取全局分类器实例"""
    global _classifier
    if _classifier is None:
        _classifier = NewsClassifier()
    return _classifier


if __name__ == '__main__':
    print("=" * 60)
    print("  新闻分类器测试")
    print("=" * 60)

    # 测试分类器
    try:
        classifier = NewsClassifier()

        if classifier.is_loaded():
            # 测试样本 (使用天池数据格式 - 空格分隔的数字)
            test_texts = [
                "2967 6758 339 2021 1854 3731 4109 3792 4149 1519",
                "4464 486 6352 5619 2465 4802 1452 3137 5778 5445",
                "7346 4068 5074 3747 5681 6093 1777 2226 7354 6301"
            ]

            print("\n分类测试:")
            print("-" * 60)
            for text in test_texts:
                result = classifier.predict(text)
                probs = classifier.predict_top_k(text, k=3)
                print(f"输入: {text[:50]}...")
                print(f"预测: {result}")
                print(f"Top-3: {probs}")
                print("-" * 60)
        else:
            print("模型未加载，跳过测试")

    except Exception as e:
        print(f"测试失败: {e}")
        print("请先训练模型: python -m ml_model.train")
