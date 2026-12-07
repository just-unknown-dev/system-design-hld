# The booking service: Python 3.14.10 (slim), psycopg for Postgres, pytest for the tests.
FROM python:3.14-slim@sha256:930e1abba7c4e8f96ed93e8012c35d174d7732752731bbd5e8e757d7ec6f3966
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
# LLD01's files (lld01/) are importable as they are: `from booking import ...`
ENV PYTHONPATH=/app/lld01:/app PYTHONDONTWRITEBYTECODE=1
CMD ["python", "server.py"]
