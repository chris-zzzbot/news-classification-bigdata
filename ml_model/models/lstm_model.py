# -*- coding: utf-8 -*-
"""
LSTM模型 - 用于文本分类
"""
import torch
import torch.nn as nn
import torch.nn.functional as F
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from config.model_config import ModelConfig


class TextLSTM(nn.Module):
    """
    LSTM文本分类模型

    结构:
    - Embedding层
    - 双向LSTM
    - 注意力机制(可选)
    - 全连接层
    """

    def __init__(self, vocab_size=None, embedding_dim=None, hidden_size=None,
                 num_layers=None, num_classes=None, dropout=None, bidirectional=True):
        super(TextLSTM, self).__init__()

        # 使用配置或默认值
        self.vocab_size = vocab_size or ModelConfig.VOCAB_SIZE
        self.embedding_dim = embedding_dim or ModelConfig.EMBEDDING_DIM
        self.hidden_size = hidden_size or ModelConfig.LSTM_HIDDEN_SIZE
        self.num_layers = num_layers or ModelConfig.LSTM_NUM_LAYERS
        self.num_classes = num_classes or ModelConfig.NUM_CLASSES
        self.dropout_rate = dropout or ModelConfig.DROPOUT_RATE
        self.bidirectional = bidirectional
        self.num_directions = 2 if bidirectional else 1

        # Embedding层
        self.embedding = nn.Embedding(self.vocab_size, self.embedding_dim, padding_idx=0)

        # LSTM层
        self.lstm = nn.LSTM(
            input_size=self.embedding_dim,
            hidden_size=self.hidden_size,
            num_layers=self.num_layers,
            batch_first=True,
            dropout=self.dropout_rate if self.num_layers > 1 else 0,
            bidirectional=self.bidirectional
        )

        # Dropout
        self.dropout = nn.Dropout(self.dropout_rate)

        # 全连接层
        self.fc = nn.Linear(self.hidden_size * self.num_directions, self.num_classes)

    def forward(self, x):
        """
        前向传播

        Args:
            x: 输入序列 [batch_size, seq_len]

        Returns:
            输出logits [batch_size, num_classes]
        """
        # Embedding: [batch_size, seq_len, embedding_dim]
        embedded = self.embedding(x)

        # LSTM: output [batch_size, seq_len, hidden_size * num_directions]
        #       h_n [num_layers * num_directions, batch_size, hidden_size]
        lstm_out, (h_n, c_n) = self.lstm(embedded)

        # 取最后一个时间步的输出(双向时拼接)
        if self.bidirectional:
            # 拼接前向和后向的最后隐藏状态
            hidden = torch.cat((h_n[-2, :, :], h_n[-1, :, :]), dim=1)
        else:
            hidden = h_n[-1, :, :]

        # Dropout
        hidden = self.dropout(hidden)

        # 全连接层
        output = self.fc(hidden)

        return output

    def predict_proba(self, x):
        """预测概率"""
        logits = self.forward(x)
        return F.softmax(logits, dim=1)


class TextLSTMWithAttention(nn.Module):
    """带注意力机制的LSTM模型"""

    def __init__(self, vocab_size=None, embedding_dim=None, hidden_size=None,
                 num_layers=None, num_classes=None, dropout=None):
        super(TextLSTMWithAttention, self).__init__()

        self.vocab_size = vocab_size or ModelConfig.VOCAB_SIZE
        self.embedding_dim = embedding_dim or ModelConfig.EMBEDDING_DIM
        self.hidden_size = hidden_size or ModelConfig.LSTM_HIDDEN_SIZE
        self.num_layers = num_layers or ModelConfig.LSTM_NUM_LAYERS
        self.num_classes = num_classes or ModelConfig.NUM_CLASSES
        self.dropout_rate = dropout or ModelConfig.DROPOUT_RATE

        # Embedding层
        self.embedding = nn.Embedding(self.vocab_size, self.embedding_dim, padding_idx=0)

        # 双向LSTM
        self.lstm = nn.LSTM(
            input_size=self.embedding_dim,
            hidden_size=self.hidden_size,
            num_layers=self.num_layers,
            batch_first=True,
            dropout=self.dropout_rate if self.num_layers > 1 else 0,
            bidirectional=True
        )

        # 注意力层
        self.attention = nn.Linear(self.hidden_size * 2, 1)

        # Dropout
        self.dropout = nn.Dropout(self.dropout_rate)

        # 全连接层
        self.fc = nn.Linear(self.hidden_size * 2, self.num_classes)

    def attention_layer(self, lstm_output):
        """
        注意力机制

        Args:
            lstm_output: LSTM输出 [batch_size, seq_len, hidden_size * 2]

        Returns:
            加权后的表示 [batch_size, hidden_size * 2]
        """
        # 计算注意力分数
        attention_scores = self.attention(lstm_output).squeeze(-1)  # [batch_size, seq_len]
        attention_weights = F.softmax(attention_scores, dim=1)  # [batch_size, seq_len]

        # 加权求和
        context = torch.bmm(attention_weights.unsqueeze(1), lstm_output).squeeze(1)

        return context, attention_weights

    def forward(self, x):
        """前向传播"""
        # Embedding
        embedded = self.embedding(x)

        # LSTM
        lstm_out, _ = self.lstm(embedded)

        # 注意力
        context, _ = self.attention_layer(lstm_out)

        # Dropout
        context = self.dropout(context)

        # 全连接层
        output = self.fc(context)

        return output


if __name__ == '__main__':
    # 测试模型
    model = TextLSTM()
    print(f"LSTM模型结构:\n{model}")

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

    # 测试带注意力的模型
    print("\n" + "="*50)
    model_attn = TextLSTMWithAttention()
    print(f"LSTM+Attention模型结构:\n{model_attn}")
    output_attn = model_attn(x)
    print(f"输出形状: {output_attn.shape}")
