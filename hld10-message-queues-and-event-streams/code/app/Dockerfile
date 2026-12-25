# HLD10: HLD03's image (Python 3.14.10, psycopg, redis-py, HLD01's server.py and LLD01's code) + the Kafka client.
# confluent-kafka is the Python client for librdkafka (its wheel carries librdkafka inside: no other packages).
FROM hld03-app
RUN pip install --no-cache-dir --no-deps confluent-kafka==2.16.2
WORKDIR /app/hld10
# our files are mounted at /app/hld10 (compose.yaml); HLD01's server.py stays importable as it is: `import server`
ENV PYTHONPATH=/app/hld10:/app/lld01:/app PYTHONUNBUFFERED=1
CMD ["python", "service.py"]
