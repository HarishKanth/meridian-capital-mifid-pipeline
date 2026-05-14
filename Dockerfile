FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY adviser_registry.csv engagements.csv claims.csv ./
COPY pipeline.py .

RUN mkdir -p output

CMD ["python", "pipeline.py"]
