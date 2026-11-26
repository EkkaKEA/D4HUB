FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY plc_server.py ./
COPY configs ./configs

ENV PLC_CONFIG=/app/configs/plc_a.yaml

CMD ["python", "plc_server.py"]
