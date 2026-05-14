# -*- coding: utf-8 -*-
"""
模型配置 - 适配天池新闻分类数据集

数据集特点:
- 字符级别匿名处理，文本已转为数字ID序列
- 14个分类类别
- 训练集20w条样本
"""
import os

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class ModelConfig:
    # ==================== 数据路径 ====================
    DATA_DIR = os.path.join(BASE_DIR, 'data')
    RAW_DATA_DIR = os.path.join(DATA_DIR, 'raw')
    PROCESSED_DATA_DIR = os.path.join(DATA_DIR, 'processed')

    # 原始数据文件 (天池数据集)
    RAW_TRAIN_FILE = os.path.join(RAW_DATA_DIR, 'train_set.csv')

    # 划分后的数据文件
    TRAIN_FILE = os.path.join(PROCESSED_DATA_DIR, 'train.csv')
    VAL_FILE = os.path.join(PROCESSED_DATA_DIR, 'val.csv')
    TEST_FILE = os.path.join(PROCESSED_DATA_DIR, 'test.csv')

    # 词汇表文件
    VOCAB_FILE = os.path.join(PROCESSED_DATA_DIR, 'vocab.pkl')

    # 模型保存路径
    MODEL_DIR = os.path.join(BASE_DIR, 'ml_model', 'saved_models')

    # ==================== 类别配置 ====================
    # 天池新闻分类 - 14个类别
    # label: 0-13 对应以下类别
    CATEGORIES = [
        '财经',  # 0
        '彩票',  # 1
        '房产',  # 2
        '股票',  # 3
        '家居',  # 4
        '教育',  # 5
        '科技',  # 6
        '社会',  # 7
        '时尚',  # 8
        '时政',  # 9
        '体育',  # 10
        '星座',  # 11
        '游戏',  # 12
        '娱乐',  # 13
    ]
    NUM_CLASSES = len(CATEGORIES)

    # 类别ID到名称的映射
    ID_TO_CATEGORY = {i: cat for i, cat in enumerate(CATEGORIES)}
    CATEGORY_TO_ID = {cat: i for i, cat in enumerate(CATEGORIES)}

    # ==================== 文本处理参数 ====================
    # 天池数据集已经是数字ID序列，不需要分词
    MAX_SEQUENCE_LENGTH = 512  # 最大序列长度（根据数据集特点调整）
    VOCAB_SIZE = 8000  # 词汇表大小（数据集中最大token约7500+）
    EMBEDDING_DIM = 128  # 词向量维度

    # ==================== 训练参数 ====================
    BATCH_SIZE = 128  # 批大小
    EPOCHS = 10  # 训练轮数
    LEARNING_RATE = 0.001  # 学习率
    DROPOUT_RATE = 0.5  # Dropout比率

    # 数据划分比例
    TRAIN_RATIO = 0.8  # 训练集比例
    VAL_RATIO = 0.1  # 验证集比例
    TEST_RATIO = 0.1  # 测试集比例

    # ==================== CNN模型参数 ====================
    CNN_FILTERS = 256  # 卷积核数量
    CNN_KERNEL_SIZES = [2, 3, 4]  # 卷积核尺寸

    # ==================== LSTM模型参数 ====================
    LSTM_HIDDEN_SIZE = 128  # LSTM隐藏层大小
    LSTM_NUM_LAYERS = 2  # LSTM层数

    # ==================== 设备配置 ====================
    @classmethod
    def get_device(cls):
        """获取计算设备"""
        import torch
        if torch.cuda.is_available():
            return torch.device('cuda')
        return torch.device('cpu')
