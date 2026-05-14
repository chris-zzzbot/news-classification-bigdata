# -*- coding: utf-8 -*-
"""
模型训练模块 - 适配天池新闻分类数据集

训练流程:
1. 划分数据集 (train/val/test)
2. 预处理数据 (解析数字序列、填充/截断)
3. 训练模型 (TextCNN/LSTM)
4. 评估并保存最佳模型
"""
import os
import sys
import time
import torch
import torch.nn as nn
import torch.optim as optim
from torch.utils.data import Dataset, DataLoader
import numpy as np
from typing import Tuple, List

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.model_config import ModelConfig
from data_collection.data_loader import DataLoader as NewsDataLoader
from data_collection.data_preprocessor import DataPreprocessor
from ml_model.models.text_cnn import TextCNN
from ml_model.models.lstm_model import TextLSTM


class NewsDataset(Dataset):
    """新闻数据集"""

    def __init__(self, sequences: List[List[int]], labels: List[int]):
        self.sequences = torch.LongTensor(sequences)
        self.labels = torch.LongTensor(labels)

    def __len__(self):
        return len(self.labels)

    def __getitem__(self, idx):
        return self.sequences[idx], self.labels[idx]


class ModelTrainer:
    """模型训练器"""

    def __init__(self, model_type: str = 'textcnn'):
        """
        初始化训练器

        Args:
            model_type: 模型类型 ('textcnn' 或 'lstm')
        """
        self.model_type = model_type
        self.model = None
        self.device = ModelConfig.get_device()
        self.preprocessor = DataPreprocessor()
        self.data_loader = NewsDataLoader()

        print(f"使用设备: {self.device}")
        print(f"模型类型: {self.model_type}")
        print(f"类别数量: {ModelConfig.NUM_CLASSES}")
        print(f"类别列表: {ModelConfig.CATEGORIES}")

    def build_model(self):
        """构建模型"""
        if self.model_type == 'textcnn':
            self.model = TextCNN()
        elif self.model_type == 'lstm':
            self.model = TextLSTM()
        else:
            raise ValueError(f"不支持的模型类型: {self.model_type}")

        self.model = self.model.to(self.device)

        # 打印模型信息
        total_params = sum(p.numel() for p in self.model.parameters())
        print(f"模型已构建: {self.model_type}")
        print(f"模型参数量: {total_params:,}")
        return self.model

    def prepare_data(self) -> Tuple[DataLoader, DataLoader, DataLoader]:
        """准备数据"""
        # 1. 划分数据集
        print("\n" + "=" * 60)
        print("  Step 1: 划分数据集")
        print("=" * 60)
        self.data_loader.split_dataset()

        # 2. 加载数据
        print("\n" + "=" * 60)
        print("  Step 2: 加载数据")
        print("=" * 60)
        train_data = self.data_loader.load_train_data()
        val_data = self.data_loader.load_val_data()
        test_data = self.data_loader.load_test_data()

        print(f"训练集: {len(train_data)} 条")
        print(f"验证集: {len(val_data)} 条")
        print(f"测试集: {len(test_data)} 条")

        # 3. 处理数据
        print("\n" + "=" * 60)
        print("  Step 3: 预处理数据")
        print("=" * 60)
        train_seq, train_labels = self.preprocessor.process_data(train_data)
        val_seq, val_labels = self.preprocessor.process_data(val_data)
        test_seq, test_labels = self.preprocessor.process_data(test_data)

        # 保存预处理配置
        self.preprocessor.save_config()

        # 4. 创建数据加载器
        print("\n创建PyTorch DataLoader...")
        train_dataset = NewsDataset(train_seq, train_labels)
        val_dataset = NewsDataset(val_seq, val_labels)
        test_dataset = NewsDataset(test_seq, test_labels)

        train_loader = DataLoader(
            train_dataset,
            batch_size=ModelConfig.BATCH_SIZE,
            shuffle=True,
            num_workers=0,
            pin_memory=True if self.device.type == 'cuda' else False
        )
        val_loader = DataLoader(
            val_dataset,
            batch_size=ModelConfig.BATCH_SIZE,
            shuffle=False,
            num_workers=0
        )
        test_loader = DataLoader(
            test_dataset,
            batch_size=ModelConfig.BATCH_SIZE,
            shuffle=False,
            num_workers=0
        )

        print(f"训练集Batch数: {len(train_loader)}")
        print(f"验证集Batch数: {len(val_loader)}")
        print(f"测试集Batch数: {len(test_loader)}")

        return train_loader, val_loader, test_loader

    def train_epoch(self, train_loader: DataLoader, criterion, optimizer) -> Tuple[float, float]:
        """训练一个epoch"""
        self.model.train()
        total_loss = 0
        correct = 0
        total = 0

        for batch_idx, (sequences, labels) in enumerate(train_loader):
            sequences = sequences.to(self.device)
            labels = labels.to(self.device)

            optimizer.zero_grad()
            outputs = self.model(sequences)
            loss = criterion(outputs, labels)
            loss.backward()
            optimizer.step()

            total_loss += loss.item()
            _, predicted = outputs.max(1)
            total += labels.size(0)
            correct += predicted.eq(labels).sum().item()

            if (batch_idx + 1) % 200 == 0:
                batch_acc = 100. * correct / total
                print(f"  Batch {batch_idx + 1}/{len(train_loader)}, "
                      f"Loss: {loss.item():.4f}, Acc: {batch_acc:.2f}%")

        avg_loss = total_loss / len(train_loader)
        accuracy = 100. * correct / total
        return avg_loss, accuracy

    def evaluate(self, data_loader: DataLoader, criterion) -> Tuple[float, float]:
        """评估模型"""
        self.model.eval()
        total_loss = 0
        correct = 0
        total = 0

        with torch.no_grad():
            for sequences, labels in data_loader:
                sequences = sequences.to(self.device)
                labels = labels.to(self.device)

                outputs = self.model(sequences)
                loss = criterion(outputs, labels)

                total_loss += loss.item()
                _, predicted = outputs.max(1)
                total += labels.size(0)
                correct += predicted.eq(labels).sum().item()

        avg_loss = total_loss / len(data_loader)
        accuracy = 100. * correct / total
        return avg_loss, accuracy

    def train(self, epochs: int = None, learning_rate: float = None):
        """
        训练模型

        Args:
            epochs: 训练轮数
            learning_rate: 学习率
        """
        epochs = epochs or ModelConfig.EPOCHS
        learning_rate = learning_rate or ModelConfig.LEARNING_RATE

        print("\n" + "=" * 60)
        print("  新闻分类模型训练")
        print("=" * 60)
        print(f"训练轮数: {epochs}")
        print(f"学习率: {learning_rate}")
        print(f"批大小: {ModelConfig.BATCH_SIZE}")

        # 准备数据
        train_loader, val_loader, test_loader = self.prepare_data()

        # 构建模型
        print("\n" + "=" * 60)
        print("  Step 4: 构建模型")
        print("=" * 60)
        self.build_model()

        # 损失函数和优化器
        criterion = nn.CrossEntropyLoss()
        optimizer = optim.Adam(self.model.parameters(), lr=learning_rate)

        # 学习率调度器
        scheduler = optim.lr_scheduler.ReduceLROnPlateau(
            optimizer, mode='max', factor=0.5, patience=2
        )

        best_val_acc = 0
        no_improve_count = 0
        early_stop_patience = 5

        print("\n" + "=" * 60)
        print(f"  Step 5: 开始训练 (共 {epochs} 轮)")
        print("=" * 60)

        for epoch in range(epochs):
            start_time = time.time()

            # 训练
            train_loss, train_acc = self.train_epoch(train_loader, criterion, optimizer)

            # 验证
            val_loss, val_acc = self.evaluate(val_loader, criterion)

            # 更新学习率
            scheduler.step(val_acc)

            elapsed = time.time() - start_time
            print(f"\nEpoch {epoch + 1}/{epochs} ({elapsed:.1f}s)")
            print(f"  训练 - Loss: {train_loss:.4f}, Acc: {train_acc:.2f}%")
            print(f"  验证 - Loss: {val_loss:.4f}, Acc: {val_acc:.2f}%")

            # 保存最佳模型
            if val_acc > best_val_acc:
                best_val_acc = val_acc
                self.save_model('best_model.pth')
                print(f"  [NEW BEST] 保存最佳模型 (Acc: {val_acc:.2f}%)")
                no_improve_count = 0
            else:
                no_improve_count += 1
                print(f"  验证准确率未提升 ({no_improve_count}/{early_stop_patience})")

            # 早停
            if no_improve_count >= early_stop_patience:
                print(f"\n早停: 验证准确率连续 {early_stop_patience} 轮未提升")
                break

        # 测试
        print("\n" + "=" * 60)
        print("  Step 6: 测试集评估")
        print("=" * 60)
        self.load_model('best_model.pth')
        test_loss, test_acc = self.evaluate(test_loader, criterion)
        print(f"测试集 - Loss: {test_loss:.4f}, Acc: {test_acc:.2f}%")

        print("\n" + "=" * 60)
        print("  训练完成!")
        print("=" * 60)
        print(f"最佳验证准确率: {best_val_acc:.2f}%")
        print(f"测试集准确率: {test_acc:.2f}%")
        print(f"模型保存位置: {os.path.join(ModelConfig.MODEL_DIR, 'best_model.pth')}")

        return test_acc

    def save_model(self, filename: str):
        """保存模型"""
        os.makedirs(ModelConfig.MODEL_DIR, exist_ok=True)
        path = os.path.join(ModelConfig.MODEL_DIR, filename)
        torch.save({
            'model_type': self.model_type,
            'model_state_dict': self.model.state_dict(),
            'vocab_size': ModelConfig.VOCAB_SIZE,
            'num_classes': ModelConfig.NUM_CLASSES,
            'max_length': ModelConfig.MAX_SEQUENCE_LENGTH,
            'categories': ModelConfig.CATEGORIES
        }, path)

    def load_model(self, filename: str):
        """加载模型"""
        path = os.path.join(ModelConfig.MODEL_DIR, filename)
        checkpoint = torch.load(path, map_location=self.device)
        self.model.load_state_dict(checkpoint['model_state_dict'])
        print(f"模型已加载: {path}")


def main():
    """主函数"""
    import argparse
    parser = argparse.ArgumentParser(description='新闻分类模型训练')
    parser.add_argument('--model', type=str, default='textcnn',
                        choices=['textcnn', 'lstm'], help='模型类型')
    parser.add_argument('--epochs', type=int, default=10, help='训练轮数')
    parser.add_argument('--lr', type=float, default=0.001, help='学习率')
    args = parser.parse_args()

    # 检查原始数据是否存在
    if not os.path.exists(ModelConfig.RAW_TRAIN_FILE):
        print(f"错误: 原始训练数据不存在!")
        print(f"请将数据文件放到: {ModelConfig.RAW_TRAIN_FILE}")
        return

    # 训练模型
    trainer = ModelTrainer(model_type=args.model)
    trainer.train(epochs=args.epochs, learning_rate=args.lr)


if __name__ == '__main__':
    main()
