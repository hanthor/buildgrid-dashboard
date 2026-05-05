FROM python:3.12-slim

WORKDIR /app
COPY dashboard.py .
COPY projects.json .

# SSH client for remote metrics (Bihar CPU, kubectl psql)
RUN apt-get update && apt-get install -y --no-install-recommends \
    openssh-client \
    && rm -rf /var/lib/apt/lists/*

EXPOSE 8765

CMD ["python3", "dashboard.py"]
