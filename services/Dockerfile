# One image for every MARLEY Python service (api, ais-producer; later stream-processor and agent).
# Each Compose service picks its own command. Build context: services/.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app/src
WORKDIR /app

# The pip cache lives in BuildKit, not in the image: rebuilds reuse downloaded wheels.
COPY api/requirements.txt requirements-api.txt
COPY ais-producer/requirements.txt requirements-ais-producer.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements-api.txt -r requirements-ais-producer.txt

COPY api/app ./app
COPY ais-producer/src ./src
RUN useradd --create-home --uid 10001 marley
USER marley
