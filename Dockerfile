FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml ./
COPY bitsanta/ ./bitsanta/
RUN python -m pip install --no-cache-dir . \
    && groupadd --gid 10001 bitsanta \
    && useradd --system --uid 10001 --gid 10001 --home-dir /nonexistent bitsanta \
    && mkdir -p /var/lib/bitsanta/data \
    && chown 10001:10001 /var/lib/bitsanta/data

USER 10001:10001
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
CMD ["python", "-m", "bitsanta"]
