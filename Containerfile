FROM python:3.12-slim

WORKDIR /app
COPY dashboard.py .
COPY projects.json .

RUN apt-get update && apt-get install -y --no-install-recommends \
    openssh-client \
    postgresql-client \
    && rm -rf /var/lib/apt/lists/*

EXPOSE 8765

CMD ["python3", "dashboard.py"]
