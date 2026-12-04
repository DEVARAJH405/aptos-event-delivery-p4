FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/srv/app

WORKDIR /srv/app

RUN apt-get update && \
    apt-get upgrade -y --no-install-recommends && \
    rm -rf /var/lib/apt/lists/* && \
    groupadd -r appuser && useradd -r -g appuser appuser

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ ./app/
COPY harness/ ./harness/
COPY scripts/ ./scripts/

RUN mkdir -p /srv/app/data && chown -R appuser:appuser /srv/app

USER appuser

EXPOSE 8080 9101

CMD ["gunicorn", "-b", "0.0.0.0:8080", "--workers", "2", "--threads", "8", "app.api:create_wsgi_app()"]
