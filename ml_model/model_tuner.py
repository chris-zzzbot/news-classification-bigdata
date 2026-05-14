# -*- coding: utf-8 -*-
"""
模型调优模块
包括：早停、学习率调度、超参数搜索、模型对比
"""
import os
import sys
import json
import time
import torch
import torch.nn as nn
import torch.optim as optim
from torch.utils.data import DataLoader
import numpy as np
from typing import Dict, List, Tuple, Optional
from dataclasses import dataclass, asdict
import copy

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.model_config import ModelConfig
from ml_model.models.text_cnn import TextCNN
from ml_model.models.lstm_model import TextLSTM


@dataclass
class HyperParams:
    """超参数配置"""
    model_type: str = 'textcnn'
    learning_rate: float = 0.001
    batch_size: int = 64
    embedding_dim: int = 128
    hidden_dim: int = 256
    num_filters: int = 100
    kernel_sizes: Tuple[int, ...] = (2, 3, 4)
    dropout: float = 0.5
    weight_decay: float = 1e-4
    epochs: int = 10


class EarlyStopping:
    """早停机制"""

    def __init__(self, patience: int = 5, min_delta: float = 0.001, mode: str = 'max'):
        """
        Args:
            patience: 容忍多少个epoch没有改善
            min_delta: 最小改善阈值
            mode: 'max'表示监控指标越大越好，'min'表示越小越好
        """
        self.patience = patience
        self.min_delta = min_delta
        self.mode = mode
        self.counter = 0
        self.best_score = None
        self.early_stop = False
        self.best_model_state = None

    def __call__(self, score: float, model: nn.Module) -> bool:
        """
        检查是否应该早停

        Args:
            score: 当前指标值
            model: 当前模型

        Returns:
            是否应该早停
        """
        if self.best_score is None:
            self.best_score = score
            self.best_model_state = copy.deepcopy(model.state_dict())
            return False

        if self.mode == 'max':
            improved = score > self.best_score + self.min_delta
        else:
            improved = score < self.best_score - self.min_delta

        if improved:
            self.best_score = score
            self.best_model_state = copy.deepcopy(model.state_dict())
            self.counter = 0
        else:
            self.counter += 1
            if self.counter >= self.patience:
                self.early_stop = True

        return self.early_stop

    def load_best_model(self, model: nn.Module):
        """加载最佳模型"""
        if self.best_model_state:
            model.load_state_dict(self.best_model_state)


class LRSchedulerFactory:
    """学习率调度器工厂"""

    @staticmethod
    def create(scheduler_type: str, optimizer, **kwargs):
        """
        创建学习率调度器

        Args:
            scheduler_type: 调度器类型
            optimizer: 优化器
            **kwargs: 额外参数
        """
        schedulers = {
            'step': lambda: optim.lr_scheduler.StepLR(
                optimizer,
                step_size=kwargs.get('step_size', 3),
                gamma=kwargs.get('gamma', 0.1)
            ),
            'cosine': lambda: optim.lr_scheduler.CosineAnnealingLR(
                optimizer,
                T_max=kwargs.get('T_max', 10),
                eta_min=kwargs.get('eta_min', 1e-6)
            ),
            'plateau': lambda: optim.lr_scheduler.ReduceLROnPlateau(
                optimizer,
                mode=kwargs.get('mode', 'max'),
                factor=kwargs.get('factor', 0.5),
                patience=kwargs.get('patience', 2),
                min_lr=kwargs.get('min_lr', 1e-6)
            ),
            'warmup_cosine': lambda: WarmupCosineScheduler(
                optimizer,
                warmup_epochs=kwargs.get('warmup_epochs', 2),
                total_epochs=kwargs.get('total_epochs', 10)
            ),
            'exponential': lambda: optim.lr_scheduler.ExponentialLR(
                optimizer,
                gamma=kwargs.get('gamma', 0.95)
            )
        }

        if scheduler_type not in schedulers:
            raise ValueError(f"不支持的调度器类型: {scheduler_type}")

        return schedulers[scheduler_type]()


class WarmupCosineScheduler:
    """带预热的余弦退火调度器"""

    def __init__(self, optimizer, warmup_epochs: int, total_epochs: int):
        self.optimizer = optimizer
        self.warmup_epochs = warmup_epochs
        self.total_epochs = total_epochs
        self.base_lrs = [group['lr'] for group in optimizer.param_groups]
        self.current_epoch = 0

    def step(self):
        self.current_epoch += 1
        if self.current_epoch <= self.warmup_epochs:
            # 线性预热
            lr_scale = self.current_epoch / self.warmup_epochs
        else:
            # 余弦退火
            progress = (self.current_epoch - self.warmup_epochs) / (self.total_epochs - self.warmup_epochs)
            lr_scale = 0.5 * (1 + np.cos(np.pi * progress))

        for param_group, base_lr in zip(self.optimizer.param_groups, self.base_lrs):
            param_group['lr'] = base_lr * lr_scale

    def get_last_lr(self):
        return [group['lr'] for group in self.optimizer.param_groups]


class ModelTuner:
    """模型调优器"""

    def __init__(self):
        self.device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
        self.results = []

    def create_model(self, params: HyperParams) -> nn.Module:
        """根据超参数创建模型"""
        if params.model_type == 'textcnn':
            model = TextCNN(
                vocab_size=ModelConfig.VOCAB_SIZE,
                embedding_dim=params.embedding_dim,
                num_classes=ModelConfig.NUM_CLASSES,
                num_filters=params.num_filters,
                kernel_sizes=params.kernel_sizes,
                dropout=params.dropout
            )
        elif params.model_type == 'lstm':
            model = TextLSTM(
                vocab_size=ModelConfig.VOCAB_SIZE,
                embedding_dim=params.embedding_dim,
                hidden_dim=params.hidden_dim,
                num_classes=ModelConfig.NUM_CLASSES,
                num_layers=2,
                dropout=params.dropout,
                bidirectional=True
            )
        else:
            raise ValueError(f"不支持的模型类型: {params.model_type}")

        return model.to(self.device)

    def train_with_params(
        self,
        params: HyperParams,
        train_loader: DataLoader,
        val_loader: DataLoader,
        use_early_stopping: bool = True,
        scheduler_type: str = 'cosine'
    ) -> Dict:
        """
        使用指定超参数训练模型

        Args:
            params: 超参数
            train_loader: 训练数据加载器
            val_loader: 验证数据加载器
            use_early_stopping: 是否使用早停
            scheduler_type: 学习率调度器类型

        Returns:
            训练结果
        """
        print(f"\n{'='*60}")
        print(f"训练参数: {params.model_type}")
        print(f"Learning Rate: {params.learning_rate}, Dropout: {params.dropout}")
        print(f"{'='*60}")

        model = self.create_model(params)
        criterion = nn.CrossEntropyLoss()
        optimizer = optim.Adam(
            model.parameters(),
            lr=params.learning_rate,
            weight_decay=params.weight_decay
        )

        # 创建学习率调度器
        scheduler = LRSchedulerFactory.create(
            scheduler_type, optimizer,
            T_max=params.epochs,
            total_epochs=params.epochs
        )

        # 早停
        early_stopper = EarlyStopping(patience=5, min_delta=0.001) if use_early_stopping else None

        history = {
            'train_loss': [], 'train_acc': [],
            'val_loss': [], 'val_acc': [],
            'lr': []
        }

        best_val_acc = 0
        start_time = time.time()

        for epoch in range(params.epochs):
            # 训练
            model.train()
            train_loss, train_correct, train_total = 0, 0, 0

            for sequences, labels in train_loader:
                sequences = sequences.to(self.device)
                labels = labels.to(self.device)

                optimizer.zero_grad()
                outputs = model(sequences)
                loss = criterion(outputs, labels)
                loss.backward()

                # 梯度裁剪
                torch.nn.utils.clip_grad_norm_(model.parameters(), max_norm=1.0)

                optimizer.step()

                train_loss += loss.item()
                _, predicted = outputs.max(1)
                train_total += labels.size(0)
                train_correct += predicted.eq(labels).sum().item()

            train_loss /= len(train_loader)
            train_acc = 100. * train_correct / train_total

            # 验证
            model.eval()
            val_loss, val_correct, val_total = 0, 0, 0

            with torch.no_grad():
                for sequences, labels in val_loader:
                    sequences = sequences.to(self.device)
                    labels = labels.to(self.device)

                    outputs = model(sequences)
                    loss = criterion(outputs, labels)

                    val_loss += loss.item()
                    _, predicted = outputs.max(1)
                    val_total += labels.size(0)
                    val_correct += predicted.eq(labels).sum().item()

            val_loss /= len(val_loader)
            val_acc = 100. * val_correct / val_total

            # 记录历史
            current_lr = optimizer.param_groups[0]['lr']
            history['train_loss'].append(train_loss)
            history['train_acc'].append(train_acc)
            history['val_loss'].append(val_loss)
            history['val_acc'].append(val_acc)
            history['lr'].append(current_lr)

            print(f"Epoch {epoch+1}/{params.epochs} | "
                  f"Train Loss: {train_loss:.4f}, Acc: {train_acc:.2f}% | "
                  f"Val Loss: {val_loss:.4f}, Acc: {val_acc:.2f}% | "
                  f"LR: {current_lr:.6f}")

            if val_acc > best_val_acc:
                best_val_acc = val_acc

            # 更新学习率
            if isinstance(scheduler, optim.lr_scheduler.ReduceLROnPlateau):
                scheduler.step(val_acc)
            else:
                scheduler.step()

            # 早停检查
            if early_stopper and early_stopper(val_acc, model):
                print(f"早停触发于 epoch {epoch+1}")
                early_stopper.load_best_model(model)
                break

        total_time = time.time() - start_time

        result = {
            'params': asdict(params),
            'best_val_acc': best_val_acc,
            'final_train_acc': train_acc,
            'final_val_acc': val_acc,
            'total_time': total_time,
            'history': history,
            'model': model
        }

        self.results.append(result)
        return result

    def grid_search(
        self,
        train_loader: DataLoader,
        val_loader: DataLoader,
        param_grid: Dict[str, List]
    ) -> Dict:
        """
        网格搜索超参数

        Args:
            train_loader: 训练数据加载器
            val_loader: 验证数据加载器
            param_grid: 参数网格，如 {'learning_rate': [0.001, 0.01], 'dropout': [0.3, 0.5]}

        Returns:
            最佳结果
        """
        from itertools import product

        # 生成所有参数组合
        keys = list(param_grid.keys())
        combinations = list(product(*[param_grid[k] for k in keys]))

        print(f"\n网格搜索: 共 {len(combinations)} 种参数组合")

        best_result = None
        best_acc = 0

        for i, combo in enumerate(combinations):
            param_dict = dict(zip(keys, combo))
            params = HyperParams(**param_dict)

            print(f"\n[{i+1}/{len(combinations)}] 测试参数: {param_dict}")

            result = self.train_with_params(params, train_loader, val_loader)

            if result['best_val_acc'] > best_acc:
                best_acc = result['best_val_acc']
                best_result = result

        print(f"\n{'='*60}")
        print(f"最佳验证准确率: {best_acc:.2f}%")
        print(f"最佳参数: {best_result['params']}")
        print(f"{'='*60}")

        return best_result

    def compare_models(
        self,
        train_loader: DataLoader,
        val_loader: DataLoader,
        test_loader: DataLoader
    ) -> Dict:
        """
        对比不同模型

        Args:
            train_loader: 训练数据
            val_loader: 验证数据
            test_loader: 测试数据

        Returns:
            对比结果
        """
        print("\n" + "="*60)
        print("  模型对比实验")
        print("="*60)

        models_config = [
            HyperParams(model_type='textcnn', epochs=5),
            HyperParams(model_type='lstm', epochs=5),
        ]

        comparison = []

        for config in models_config:
            print(f"\n训练 {config.model_type.upper()} 模型...")
            result = self.train_with_params(config, train_loader, val_loader)

            # 测试集评估
            model = result['model']
            model.eval()
            criterion = nn.CrossEntropyLoss()

            test_loss, test_correct, test_total = 0, 0, 0
            with torch.no_grad():
                for sequences, labels in test_loader:
                    sequences = sequences.to(self.device)
                    labels = labels.to(self.device)
                    outputs = model(sequences)
                    loss = criterion(outputs, labels)
                    test_loss += loss.item()
                    _, predicted = outputs.max(1)
                    test_total += labels.size(0)
                    test_correct += predicted.eq(labels).sum().item()

            test_acc = 100. * test_correct / test_total

            comparison.append({
                'model_type': config.model_type,
                'val_acc': result['best_val_acc'],
                'test_acc': test_acc,
                'train_time': result['total_time']
            })

        # 打印对比结果
        print("\n" + "="*60)
        print("  模型对比结果")
        print("="*60)
        print(f"{'模型':<15} {'验证准确率':<15} {'测试准确率':<15} {'训练时间':<15}")
        print("-"*60)
        for item in comparison:
            print(f"{item['model_type']:<15} {item['val_acc']:.2f}%{'':<9} "
                  f"{item['test_acc']:.2f}%{'':<9} {item['train_time']:.1f}s")

        return comparison

    def save_results(self, save_path: str):
        """保存调优结果"""
        serializable_results = []
        for r in self.results:
            result_copy = {k: v for k, v in r.items() if k != 'model'}
            serializable_results.append(result_copy)

        os.makedirs(os.path.dirname(save_path), exist_ok=True)
        with open(save_path, 'w', encoding='utf-8') as f:
            json.dump(serializable_results, f, ensure_ascii=False, indent=2)
        print(f"调优结果已保存: {save_path}")


if __name__ == '__main__':
    # 示例用法
    print("模型调优模块加载成功")
    print("使用方法:")
    print("  tuner = ModelTuner()")
    print("  result = tuner.train_with_params(HyperParams(), train_loader, val_loader)")
