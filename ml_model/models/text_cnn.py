# -*- coding: utf-8 -*-
"""
TextCNN模型 - 用于文本分类
"""
import torch
import torch.nn as nn
import torch.nn.functional as F
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from config.model_config import ModelConfig


class TextCNN(nn.Module):
    """
    TextCNN文本分类模型

    结构:
    - Embedding层
    - 多个不同大小的卷积核
    - 最大池化
    - 全连接层
    """

    def __init__(self, vocab_size=None, embedding_dim=None, num_classes=None,
                 kernel_sizes=None, num_filters=None, dropout=None):
        super(TextCNN, self).__init__()

        # 使用配置或默认值
        self.vocab_size = vocab_size or ModelConfig.VOCAB_SIZE
        self.embedding_dim = embedding_dim or ModelConfig.EMBEDDING_DIM
        self.num_classes = num_classes or ModelConfig.NUM_CLASSES
        self.kernel_sizes = kernel_sizes or ModelConfig.CNN_KERNEL_SIZES
        self.num_filters = num_filters or ModelConfig.CNN_FILTERS
        self.dropout_rate = dropout or ModelConfig.DROPOUT_RATE

        # Embedding层
        self.embedding = nn.Embedding(self.vocab_size, self.embedding_dim, padding_idx=0)

        # 多个卷积层
        self.convs = nn.ModuleList([
            nn.Conv2d(1, self.num_filters, (k, self.embedding_dim))
            for k in self.kernel_sizes
        ])

        # Dropout
        self.dropout = nn.Dropout(self.dropout_rate)

        # 全连接层
        self.fc = nn.Linear(len(self.kernel_sizes) * self.num_filters, self.num_classes)

    def forward(self, x):
        """
        前向传播

        Args:
            x: 输入序列 [batch_size, seq_len]

        Returns:
            输出logits [batch_size, num_classes]
        """
        # Embedding: [batch_size, seq_len, embedding_dim]
        x = self.embedding(x)

        # 添加通道维度: [batch_size, 1, seq_len, embedding_dim]
        x = x.unsqueeze(1)

        # 卷积 + ReLU + 最大池化
        pooled_outputs = []
        for conv in self.convs:
            # 卷积: [batch_size, num_filters, seq_len-k+1, 1]
            conv_out = F.relu(conv(x)).squeeze(3)
            # 最大池化: [batch_size, num_filters]
            pooled = F.max_pool1d(conv_out, conv_out.size(2)).squeeze(2)
            pooled_outputs.append(pooled)

        # 拼接所有卷积结果: [batch_size, num_filters * len(kernel_sizes)]
        x = torch.cat(pooled_outputs, 1)

        # Dropout
        x = self.dropout(x)

        # 全连接层
        x = self.fc(x)

        return x

    def predict_proba(self, x):
        """预测概率"""
        logits = self.forward(x)
        return F.softmax(logits, dim=1)


if __name__ == '__main__':
    # 测试模型
    model = TextCNN()
    print(f"模型结构:\n{model}")

    # 测试输入
    batch_size = 2
    seq_len = 100
    x = torch.randint(0, ModelConfig.VOCAB_SIZE, (batch_size, seq_len))

    output = model(x)
    print(f"\n输入形状: {x.shape}")
    print(f"输出形状: {output.shape}")

    # 计算参数量
    total_params = sum(p.numel() for p in model.parameters())
    print(f"总参数量: {total_params:,}")
