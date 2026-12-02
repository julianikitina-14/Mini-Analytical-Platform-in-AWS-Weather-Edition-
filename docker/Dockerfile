# Ingestion option 2: the ingestion code as a container for ECS Fargate.
# Build from the repository root (the code lives in src/ingestion):
#   docker build -f docker/Dockerfile -t weather-ingestion .
FROM python:3.11-slim

WORKDIR /app

COPY docker/requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ingestion/weather_ingest.py src/ingestion/ecs_app.py ./

# Run as a non-root user
RUN useradd --create-home appuser
USER appuser

CMD ["python", "ecs_app.py"]
