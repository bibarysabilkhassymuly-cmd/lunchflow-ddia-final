FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

COPY proto ./proto
COPY shared ./shared
COPY services ./services

RUN python -m grpc_tools.protoc -I./proto --python_out=./shared ./proto/lunchflow.proto
