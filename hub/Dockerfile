FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY hub.py ./
COPY config.yaml ./

ENV HUB_CONFIG=/app/config.yaml

CMD ["python", "hub.py"]
