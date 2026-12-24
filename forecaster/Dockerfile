# The model is downloaded once, while the image is built. The service needs no internet.
# docker build -t constellation-forecaster:dev forecaster
FROM python:3.11-slim
RUN pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch && \
    pip install --no-cache-dir timesfm==2.0.2
RUN python -c "from huggingface_hub import snapshot_download; snapshot_download('google/timesfm-2.5-200m-pytorch', local_dir='/model', allow_patterns=['config.json', 'model.safetensors'])" && \
    chmod -R a+rX /model && test -s /model/model.safetensors
ENV MODEL=/model PYTHONUNBUFFERED=1
WORKDIR /app
COPY --chmod=0555 serve.py /app/serve.py
USER 65532:65532
CMD ["python", "/app/serve.py"]
