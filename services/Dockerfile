# One image for every MARLEY Python service: api (+ agent), ais-producer, stream-processor.
# Each Compose service picks its own command. Build context: the repository root, so the stream
# processor gets the ETA model's feature code (ml/) and business rules (pipelines/transform/rules.py)
# from the same files training uses. Allowed files: services/Dockerfile.dockerignore.
# The API also serves the React web app, built in the first stage: no separate web container.

FROM node:24-alpine AS web
WORKDIR /web
COPY services/web/package.json services/web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci --no-audit --no-fund
COPY services/web/index.html services/web/tsconfig.json services/web/vite.config.ts ./
COPY services/web/src ./src
RUN npm run build

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app/src
WORKDIR /app

# The pip cache lives in BuildKit, not in the image: rebuilds reuse downloaded wheels.
COPY services/api/requirements.txt requirements-api.txt
COPY services/ais-producer/requirements.txt requirements-ais-producer.txt
COPY services/stream-processor/requirements.txt requirements-stream-processor.txt
COPY services/agent/requirements.txt requirements-agent.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r requirements-api.txt -r requirements-ais-producer.txt \
      -r requirements-stream-processor.txt -r requirements-agent.txt && pip check

COPY services/api/app ./app
COPY services/ais-producer/src ./src
COPY services/stream-processor/src ./src
COPY services/agent/marley_agent ./src/marley_agent
COPY ml/__init__.py ml/features.py ml/model.py ./src/ml/
COPY pipelines/transform/rules.py pipelines/transform/marine.py ./src/transform/
RUN touch ./src/transform/__init__.py
COPY --from=web /web/dist ./web
RUN useradd --create-home --uid 10001 marley
USER marley
