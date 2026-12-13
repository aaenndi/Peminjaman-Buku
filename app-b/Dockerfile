FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY app-b/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY contracts/books.proto ./contracts/books.proto
COPY app-b/app ./app

RUN mkdir -p /app/app/proto /data \
    && touch /app/app/proto/__init__.py \
    && python -m grpc_tools.protoc -I./contracts --python_out=/app/app/proto --grpc_python_out=/app/app/proto ./contracts/books.proto

EXPOSE 8002 50051

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8002"]
