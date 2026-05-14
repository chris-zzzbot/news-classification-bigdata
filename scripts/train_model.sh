#!/bin/bash
# 训练模型

echo "开始训练新闻分类模型..."

cd "$(dirname "$0")/.."

# 检查数据是否存在
if [ ! -f "data/raw/cnews.train.txt" ]; then
    echo "错误: 训练数据不存在!"
    echo "请将数据集放到 data/raw/ 目录下:"
    echo "  - cnews.train.txt"
    echo "  - cnews.val.txt"
    echo "  - cnews.test.txt"
    exit 1
fi

# 训练模型
python -m ml_model.train

echo "模型训练完成!"
echo "模型保存在: ml_model/saved_models/"
