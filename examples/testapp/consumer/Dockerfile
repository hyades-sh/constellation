# Test consumer for Constellation (copy of meridiana Dockerfile.consumer).
# Build from the repository root: docker build -f examples/testapp/consumer/Dockerfile .
# The packages are pure Python, so nothing runs for the target and any machine builds for amd64 and arm64.
FROM --platform=$BUILDPLATFORM python:3.11-slim AS packages
RUN pip install --no-cache-dir --target /packages redis==8.1.0

FROM python:3.11-slim

WORKDIR /app

COPY --from=packages /packages /usr/local/lib/python3.11/site-packages

COPY examples/testapp/consumer/consumer.py /app/consumer.py

CMD ["python", "-u", "/app/consumer.py"]
