FROM ghcr.io/astral-sh/uv:0.12.1 AS uv

FROM python:3.12-slim AS base
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1
RUN useradd --uid 10001 --create-home ledger
WORKDIR /srv
COPY pyproject.toml uv.lock README.md ./

FROM base AS runtime
RUN uv sync --locked --no-default-groups --no-install-project
COPY alembic.ini ./
COPY migrations ./migrations
COPY src ./src
RUN uv sync --locked --no-default-groups --no-editable
USER ledger
EXPOSE 8000
HEALTHCHECK --interval=15s --start-period=30s --start-interval=1s --timeout=3s --retries=20 \
  CMD ["python", "-c", "import urllib.request as u; u.urlopen('http://127.0.0.1:8000/health/ready', timeout=2)"]
CMD ["python", "-m", "ledgerflow.main"]

# Load generators and audit scripts. Never part of the runtime image.
FROM base AS bench
RUN uv sync --locked --no-install-project
COPY . .
RUN uv sync --locked --no-editable
ENTRYPOINT []
CMD ["python", "--version"]
