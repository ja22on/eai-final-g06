FROM python:3.12-slim-bookworm

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY contracts ./contracts
COPY app-b ./app-b
COPY scripts ./scripts
COPY tests ./tests

RUN python -m grpc_tools.protoc -I contracts --python_out=app-b --grpc_python_out=app-b contracts/stock.proto

WORKDIR /app/app-b
ENV PYTHONPATH=/app/app-b
EXPOSE 8002 50051
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8002"]
