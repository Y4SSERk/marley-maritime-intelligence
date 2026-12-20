# One image for every MARLEY Python service: api (+ agent), ais-producer, stream-processor.
# Each Compose service picks its own command. Build context: the repository root, so the stream
# processor gets the ETA model's feature code (ml/) and business rules (pipelines/transform/rules.py)
# from the same files training uses. Allowed files: services/Dockerfile.dockerignore.
# The API also serves the React web app, built in the first stage: no separate web container.

FROM node:25-alpine AS web
WORKDIR /web
COPY services/web/package.json services/web/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci --no-audit --no-fund
COPY services/web/index.html services/web/tsconfig.json services/web/vite.config.ts ./
COPY services/web/src ./src
RUN npm run build

# Python dependencies from uv.lock into /app/.venv: third-party packages first (a layer cached until
# uv.lock changes), then the workspace packages. Only the virtualenv reaches the final image, not uv.
# No download cache: the dependency layer is rebuilt only when uv.lock changes.
FROM python:3.12-slim AS python
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/app/.venv UV_COMPILE_BYTECODE=1 UV_NO_CACHE=1 UV_PYTHON_DOWNLOADS=never
WORKDIR /src
COPY pyproject.toml uv.lock ./
COPY services/api/pyproject.toml services/api/
COPY services/ais-producer/pyproject.toml services/ais-producer/
COPY services/stream-processor/pyproject.toml services/stream-processor/
COPY services/agent/pyproject.toml services/agent/
RUN uv sync --frozen --no-dev --all-packages --no-install-workspace
COPY services/ais-producer/src services/ais-producer/src
COPY services/stream-processor/src services/stream-processor/src
COPY services/agent/marley_agent services/agent/marley_agent
RUN uv sync --frozen --no-dev --all-packages --no-editable

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PATH=/app/.venv/bin:$PATH PYTHONPATH=/app/src
WORKDIR /app
COPY --from=python /app/.venv /app/.venv
COPY services/api/app ./app
COPY ml/__init__.py ml/features.py ml/model.py ./src/ml/
COPY pipelines/transform/rules.py pipelines/transform/marine.py ./src/transform/
RUN touch ./src/transform/__init__.py
COPY --from=web /web/dist ./web
RUN useradd --create-home --uid 10001 marley
USER marley
