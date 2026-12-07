FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY order_service.py .
ENV API_HOST=0.0.0.0 ORDER_DB=/data/orders.db
CMD ["python", "order_service.py"]
