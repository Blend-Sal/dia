FROM python:3.11-slim

WORKDIR /app

COPY consumer.py .
COPY demo_data.py .
COPY db_logic.py .
COPY benchmark.py .
COPY benchmark_without_sales_event.py .
COPY live_demo.py .
COPY load_test.py .
COPY consistency_check.py .
COPY load_test_report.py .

RUN pip install --no-cache-dir kafka-python pymongo

CMD ["python", "consumer.py"]
