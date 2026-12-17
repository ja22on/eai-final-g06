FROM python:3.12-slim-bookworm

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY contracts ./contracts
COPY app-a ./app-a
COPY scripts ./scripts
COPY tests ./tests

RUN python -m grpc_tools.protoc -I contracts --python_out=app-a --grpc_python_out=app-a contracts/stock.proto

WORKDIR /app/app-a
ENV PYTHONPATH=/app/app-a
EXPOSE 8001
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8001"]
