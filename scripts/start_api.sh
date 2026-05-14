#!/bin/bash
# 启动API服务

echo "启动API服务..."

cd "$(dirname "$0")/.."

# 检查是否安装依赖
if ! python -c "import fastapi" 2>/dev/null; then
    echo "安装依赖..."
    pip install -r requirements.txt
fi

# 启动服务
echo "API服务地址: http://localhost:8000"
echo "API文档地址: http://localhost:8000/docs"
echo ""

uvicorn api.main:app --host 0.0.0.0 --port 8000 --reload
