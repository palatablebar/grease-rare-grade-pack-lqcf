FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    GREASE_DB_PATH=/data/grease_rules.db

WORKDIR /app

RUN mkdir -p /data

COPY pyproject.toml requirements.txt README.md ./
COPY src ./src
COPY docs ./docs
COPY tests ./tests
COPY samples ./samples
COPY scripts ./scripts

EXPOSE 8000

CMD ["python3", "-m", "grease_sub_rank.cli", "serve", "--host", "0.0.0.0", "--port", "8000"]
