# Slim production container for GKE & Google Cloud Artifact Registry (stays ~110MB, well under 500MB Always Free tier)
FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY backend ./backend
COPY pipelines ./pipelines
COPY mlops ./mlops
COPY index.html styles.css trackers.js app.js ./

ENV PORT=8080
ENV REDIS_HOST=redis-service
ENV GCP_PROJECT_ID=track-app-516315

EXPOSE 8080

CMD ["uvicorn", "backend.main:app", "--host", "0.0.0.0", "--port", "8080"]
