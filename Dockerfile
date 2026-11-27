FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 启动时开启 --reload，挂载代码后修改立即生效
CMD ["uvicorn", "backend.main:app", "--host", "0.0.0.0", "--port", "8111", "--reload"]