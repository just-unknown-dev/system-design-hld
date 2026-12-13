# HLD03: HLD01's booking service image (Python 3.14.10, psycopg, LLD01's code), plus the Redis client and logins.
FROM hld01-app
COPY requirements.txt /app/hld03/
RUN pip install --no-cache-dir -r /app/hld03/requirements.txt
COPY sessions.py web.py /app/hld03/
WORKDIR /app/hld03
# HLD01's server.py stays importable as it is: `import server`
ENV PYTHONPATH=/app/hld03:/app/lld01:/app
CMD ["python", "web.py"]
