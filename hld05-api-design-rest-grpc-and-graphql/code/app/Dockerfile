# HLD05: HLD01's booking service image (Python 3.14.10, psycopg 3.3.8), plus gRPC, Protocol Buffers and GraphQL.
FROM hld01-app
COPY requirements.txt /app/hld05/
# Exactly the four pinned packages and nothing else (--no-deps). grpcio's metadata also lists typing-extensions;
# the parts we use run without it on Python 3.14 (run_experiments.py records `pip freeze` in runs/environment.txt).
RUN pip install --no-cache-dir --no-deps -r /app/hld05/requirements.txt
# The gRPC code is generated from the .proto at build time: booking_pb2.py (messages), booking_pb2_grpc.py (stub, server)
COPY booking.proto /app/hld05/
RUN mkdir -p /app/gen && python -m grpc_tools.protoc -I /app/hld05 --python_out=/app/gen --grpc_python_out=/app/gen \
    /app/hld05/booking.proto
COPY *.py /app/hld05/
WORKDIR /app/hld05
ENV PYTHONPATH=/app/hld05:/app/gen PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
CMD ["python", "api.py"]
