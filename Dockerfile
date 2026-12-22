FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl git procps \
    && rm -rf /var/lib/apt/lists/*

COPY testing.txt .
RUN pip install --no-cache-dir -r testing.txt

COPY . .

EXPOSE 8000

CMD ["python3", "hub_agent.py", "--exec", "python3 test.py"]
