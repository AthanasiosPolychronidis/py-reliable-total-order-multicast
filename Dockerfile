FROM python:slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .
COPY benchmark.py .
COPY src/ ./src/

CMD ["python", "main.py"]
