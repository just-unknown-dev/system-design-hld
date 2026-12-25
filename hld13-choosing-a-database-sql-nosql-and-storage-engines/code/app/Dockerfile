# HLD13: HLD03's image (Python 3.14.10, psycopg 3.3.8, redis-py 8.2.0), plus PyMongo, MongoDB's Python driver.
# --no-deps: PyMongo's only dependency, dnspython, is for mongodb+srv:// addresses, which we don't use.
FROM hld03-app
RUN pip install --no-cache-dir --no-deps pymongo==4.20.3 \
 && python -c "import pymongo, bson; print('pymongo', pymongo.version, 'C extensions:', pymongo.has_c(), bson.has_c())"
COPY *.py /app/hld13/
WORKDIR /app/hld13
ENV PYTHONPATH=/app/hld13 PYTHONUNBUFFERED=1
CMD ["python", "-c", "print('run a driver: python patterns.py, search.py, writes.py, acid.py, ...')"]
