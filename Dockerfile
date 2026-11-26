FROM python:3.11-slim
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg wget curl fonts-dejavu-core \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY worker.py .
ENV SKIP_BOOTSTRAP=1 PYTHONUNBUFFERED=1
# optional: -e KOYEB_URL=... -e COLAB_SECRET=... -e FFMPEG_CONCURRENCY=2
CMD ["python", "worker.py"]
