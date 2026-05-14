# -*- coding: utf-8 -*-
"""
数据分析与特征工程模块
包括：数据探索、特征分析、数据质量检查、TF-IDF特征提取
"""
import os
import sys
import json
import numpy as np
import pandas as pd
from collections import Counter
from typing import List, Tuple, Dict
import matplotlib
matplotlib.use('Agg')  # 非GUI模式
import matplotlib.pyplot as plt

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.model_config import ModelConfig
from data_collection.data_loader import DataLoader
from data_collection.data_preprocessor import DataPreprocessor

# 设置中文字体
plt.rcParams['font.sans-serif'] = ['SimHei', 'Microsoft YaHei', 'WenQuanYi Micro Hei']
plt.rcParams['axes.unicode_minus'] = False


class DataAnalyzer:
    """数据分析器"""

    def __init__(self):
        self.data_loader = DataLoader()
        self.preprocessor = DataPreprocessor()
        self.analysis_result = {}

    def load_all_data(self) -> Dict[str, List]:
        """加载所有数据"""
        return {
            'train': self.data_loader.load_train_data(),
            'val': self.data_loader.load_val_data(),
            'test': self.data_loader.load_test_data()
        }

    def analyze_dataset(self, data: List[Tuple[str, str]], name: str = 'dataset') -> Dict:
        """
        分析数据集

        Args:
            data: [(label, content), ...]
            name: 数据集名称

        Returns:
            分析结果字典
        """
        print(f"\n{'='*60}")
        print(f"  数据集分析: {name}")
        print(f"{'='*60}")

        result = {
            'name': name,
            'total_samples': len(data),
            'category_distribution': {},
            'text_length_stats': {},
            'category_text_stats': {}
        }

        # 1. 类别分布
        labels = [item[0] for item in data]
        label_counts = Counter(labels)
        result['category_distribution'] = dict(label_counts)

        print(f"\n1. 样本总数: {len(data)}")
        print(f"\n2. 类别分布:")
        for cat in ModelConfig.CATEGORIES:
            count = label_counts.get(cat, 0)
            pct = count / len(data) * 100
            print(f"   {cat}: {count} ({pct:.1f}%)")

        # 2. 文本长度分析
        text_lengths = [len(item[1]) for item in data]
        result['text_length_stats'] = {
            'min': int(np.min(text_lengths)),
            'max': int(np.max(text_lengths)),
            'mean': float(np.mean(text_lengths)),
            'median': float(np.median(text_lengths)),
            'std': float(np.std(text_lengths))
        }

        print(f"\n3. 文本长度统计:")
        print(f"   最小: {result['text_length_stats']['min']}")
        print(f"   最大: {result['text_length_stats']['max']}")
        print(f"   平均: {result['text_length_stats']['mean']:.0f}")
        print(f"   中位数: {result['text_length_stats']['median']:.0f}")
        print(f"   标准差: {result['text_length_stats']['std']:.0f}")

        # 3. 各类别文本长度
        print(f"\n4. 各类别平均文本长度:")
        category_lengths = {}
        for label, content in data:
            if label not in category_lengths:
                category_lengths[label] = []
            category_lengths[label].append(len(content))

        for cat in ModelConfig.CATEGORIES:
            if cat in category_lengths:
                avg_len = np.mean(category_lengths[cat])
                result['category_text_stats'][cat] = {
                    'avg_length': float(avg_len),
                    'count': len(category_lengths[cat])
                }
                print(f"   {cat}: {avg_len:.0f} 字符")

        return result

    def analyze_text_quality(self, data: List[Tuple[str, str]]) -> Dict:
        """
        文本质量分析

        Args:
            data: [(label, content), ...]

        Returns:
            质量分析结果
        """
        print(f"\n{'='*60}")
        print(f"  文本质量分析")
        print(f"{'='*60}")

        quality = {
            'empty_count': 0,
            'short_count': 0,  # < 50字符
            'long_count': 0,   # > 5000字符
            'duplicate_count': 0,
            'invalid_label_count': 0
        }

        seen_contents = set()
        valid_labels = set(ModelConfig.CATEGORIES)

        for label, content in data:
            # 检查空文本
            if not content or len(content.strip()) == 0:
                quality['empty_count'] += 1
                continue

            # 检查过短文本
            if len(content) < 50:
                quality['short_count'] += 1

            # 检查过长文本
            if len(content) > 5000:
                quality['long_count'] += 1

            # 检查重复
            content_hash = hash(content[:500])  # 用前500字符判断
            if content_hash in seen_contents:
                quality['duplicate_count'] += 1
            seen_contents.add(content_hash)

            # 检查标签有效性
            if label not in valid_labels:
                quality['invalid_label_count'] += 1

        print(f"\n空文本数量: {quality['empty_count']}")
        print(f"过短文本(<50字符): {quality['short_count']}")
        print(f"过长文本(>5000字符): {quality['long_count']}")
        print(f"疑似重复: {quality['duplicate_count']}")
        print(f"无效标签: {quality['invalid_label_count']}")

        return quality

    def analyze_word_frequency(self, data: List[Tuple[str, str]], top_n: int = 50) -> Dict:
        """
        词频分析

        Args:
            data: [(label, content), ...]
            top_n: 返回前N个高频词

        Returns:
            词频统计结果
        """
        print(f"\n{'='*60}")
        print(f"  词频分析")
        print(f"{'='*60}")

        # 全局词频
        global_counter = Counter()
        # 各类别词频
        category_counters = {cat: Counter() for cat in ModelConfig.CATEGORIES}

        total = len(data)
        for i, (label, content) in enumerate(data):
            if (i + 1) % 10000 == 0:
                print(f"处理进度: {i + 1}/{total}")

            words = self.preprocessor.tokenize(content)
            global_counter.update(words)

            if label in category_counters:
                category_counters[label].update(words)

        # 全局高频词
        print(f"\n全局Top-{top_n}高频词:")
        top_words = global_counter.most_common(top_n)
        for i, (word, count) in enumerate(top_words[:20], 1):
            print(f"   {i:2d}. {word}: {count}")

        # 各类别特征词(TF-IDF思想)
        print(f"\n各类别特征词(区分度高的词):")
        category_features = {}

        total_docs = len(data)
        for cat in ModelConfig.CATEGORIES:
            cat_words = category_counters[cat]
            cat_total = sum(cat_words.values())

            if cat_total == 0:
                continue

            # 计算每个词在该类别中的TF-IDF得分
            word_scores = []
            for word, count in cat_words.most_common(200):
                tf = count / cat_total
                # 计算有多少个类别包含这个词
                doc_freq = sum(1 for c in category_counters.values() if word in c)
                idf = np.log(len(ModelConfig.CATEGORIES) / (doc_freq + 1))
                score = tf * idf
                word_scores.append((word, score, count))

            # 按得分排序取前10
            word_scores.sort(key=lambda x: x[1], reverse=True)
            category_features[cat] = word_scores[:10]

            feature_words = [w[0] for w in word_scores[:5]]
            print(f"   {cat}: {', '.join(feature_words)}")

        return {
            'global_top_words': top_words,
            'category_features': category_features,
            'vocabulary_size': len(global_counter)
        }

    def generate_report(self, save_path: str = None) -> Dict:
        """
        生成完整分析报告

        Args:
            save_path: 报告保存路径

        Returns:
            完整分析报告
        """
        print("\n" + "=" * 60)
        print("  开始数据分析...")
        print("=" * 60)

        all_data = self.load_all_data()
        report = {'datasets': {}}

        # 分析各数据集
        for name, data in all_data.items():
            if data:
                report['datasets'][name] = self.analyze_dataset(data, name)

        # 文本质量分析(使用训练集)
        if all_data['train']:
            report['quality'] = self.analyze_text_quality(all_data['train'])

        # 词频分析(使用训练集)
        if all_data['train']:
            report['word_frequency'] = self.analyze_word_frequency(all_data['train'])

        # 保存报告
        if save_path:
            os.makedirs(os.path.dirname(save_path), exist_ok=True)
            # 转换为可序列化格式
            serializable_report = self._make_serializable(report)
            with open(save_path, 'w', encoding='utf-8') as f:
                json.dump(serializable_report, f, ensure_ascii=False, indent=2)
            print(f"\n报告已保存到: {save_path}")

        return report

    def _make_serializable(self, obj):
        """将对象转换为可JSON序列化的格式"""
        if isinstance(obj, dict):
            return {k: self._make_serializable(v) for k, v in obj.items()}
        elif isinstance(obj, list):
            return [self._make_serializable(i) for i in obj]
        elif isinstance(obj, tuple):
            return list(obj)
        elif isinstance(obj, (np.integer, np.floating)):
            return float(obj)
        elif isinstance(obj, np.ndarray):
            return obj.tolist()
        else:
            return obj

    def plot_distribution(self, save_dir: str = None):
        """生成可视化图表"""
        if save_dir is None:
            save_dir = os.path.join(ModelConfig.DATA_DIR, 'analysis')
        os.makedirs(save_dir, exist_ok=True)

        train_data = self.data_loader.load_train_data()
        if not train_data:
            print("无训练数据")
            return

        # 1. 类别分布柱状图
        labels = [item[0] for item in train_data]
        label_counts = Counter(labels)

        fig, ax = plt.subplots(figsize=(12, 6))
        categories = ModelConfig.CATEGORIES
        counts = [label_counts.get(cat, 0) for cat in categories]

        bars = ax.bar(categories, counts, color='steelblue')
        ax.set_xlabel('类别')
        ax.set_ylabel('样本数量')
        ax.set_title('训练集类别分布')
        ax.tick_params(axis='x', rotation=45)

        for bar, count in zip(bars, counts):
            ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 50,
                   str(count), ha='center', va='bottom')

        plt.tight_layout()
        plt.savefig(os.path.join(save_dir, 'category_distribution.png'), dpi=150)
        plt.close()

        # 2. 文本长度分布直方图
        lengths = [len(item[1]) for item in train_data]

        fig, ax = plt.subplots(figsize=(10, 6))
        ax.hist(lengths, bins=50, color='steelblue', edgecolor='white')
        ax.set_xlabel('文本长度(字符)')
        ax.set_ylabel('样本数量')
        ax.set_title('文本长度分布')
        ax.axvline(np.mean(lengths), color='red', linestyle='--', label=f'平均: {np.mean(lengths):.0f}')
        ax.legend()

        plt.tight_layout()
        plt.savefig(os.path.join(save_dir, 'text_length_distribution.png'), dpi=150)
        plt.close()

        print(f"图表已保存到: {save_dir}")


class FeatureEngineering:
    """特征工程"""

    def __init__(self):
        self.preprocessor = DataPreprocessor()
        self.tfidf_vectorizer = None

    def extract_tfidf_features(self, texts: List[str], max_features: int = 5000):
        """
        提取TF-IDF特征

        Args:
            texts: 文本列表
            max_features: 最大特征数

        Returns:
            TF-IDF特征矩阵
        """
        try:
            from sklearn.feature_extraction.text import TfidfVectorizer

            # 分词后用空格连接
            processed_texts = []
            for text in texts:
                words = self.preprocessor.tokenize(text)
                processed_texts.append(' '.join(words))

            self.tfidf_vectorizer = TfidfVectorizer(
                max_features=max_features,
                ngram_range=(1, 2),
                min_df=2,
                max_df=0.95
            )

            features = self.tfidf_vectorizer.fit_transform(processed_texts)
            print(f"TF-IDF特征维度: {features.shape}")

            return features

        except ImportError:
            print("需要安装sklearn: pip install scikit-learn")
            return None

    def get_feature_names(self) -> List[str]:
        """获取特征名称"""
        if self.tfidf_vectorizer:
            return self.tfidf_vectorizer.get_feature_names_out().tolist()
        return []


if __name__ == '__main__':
    analyzer = DataAnalyzer()

    # 生成分析报告
    report_path = os.path.join(ModelConfig.DATA_DIR, 'analysis', 'data_analysis_report.json')
    report = analyzer.generate_report(report_path)

    # 生成可视化图表
    analyzer.plot_distribution()

    print("\n数据分析完成!")
