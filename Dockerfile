# syntax=docker/dockerfile:1
FROM ghcr.io/astral-sh/uv:0.13.7 AS uv
FROM python:3.15.2-slim AS python

FROM python AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_LINK_MODE=copy
WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-dev --no-install-project
COPY README.md ./
COPY src/ src/
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-dev --no-editable

FROM python AS runtime
RUN groupadd --system --gid 10001 santa \
    && useradd --no-create-home --shell /usr/sbin/nologin --uid 10001 --gid santa santa \
    && install -d -m 0750 -o santa -g santa /data
COPY --from=build /opt/venv /opt/venv
ENV DATABASE_PATH=/data/database.db \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
WORKDIR /data
USER 10001:10001
CMD ["/opt/venv/bin/santabotpython"]
