# HLD18: HLD01's booking service image (Python 3.14.10, psycopg 3.3.8), plus the Kafka client.
FROM hld01-app
COPY requirements.txt /app/hld18/
# Exactly one pinned package: confluent-kafka (its wheel carries librdkafka inside), nothing else (--no-deps).
RUN pip install --no-cache-dir --no-deps -r /app/hld18/requirements.txt
COPY *.py /app/hld18/
WORKDIR /app/hld18
ENV PYTHONPATH=/app/hld18 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
CMD ["python", "deposits_api.py"]
