FROM python:3.11-slim

WORKDIR /app

RUN mkdir -p logs
RUN apt-get update && apt-get install -y curl && rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY *.py ./

EXPOSE 5001 5002

CMD ["python", "-u", "broker.py", "broker1"]

