# HLD09: HLD01's booking service image (Python 3.14.10, psycopg 3.3.8), plus boto3, the AWS SDK for Python,
# for talking to any S3-compatible object store (here SeaweedFS) and signing upload URLs.
FROM hld01-app
COPY requirements.txt /app/hld09/
RUN pip install --no-cache-dir -r /app/hld09/requirements.txt
COPY *.py /app/hld09/
WORKDIR /app/hld09
ENV PYTHONPATH=/app/hld09:/app PYTHONUNBUFFERED=1
CMD ["python", "photos.py"]
