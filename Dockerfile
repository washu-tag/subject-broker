FROM python:3.14-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.9 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY src ./src
RUN uv sync --locked --no-dev --no-editable

FROM python:3.14-slim
RUN apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/* \
    && pip uninstall -y pip

ENV PYTHONUNBUFFERED=1 \
    HOME=/tmp \
    PATH=/app/.venv/bin:$PATH
WORKDIR /app
COPY --from=build /app/.venv /app/.venv

# UID/GID match the chart's podSecurityContext.
RUN groupadd --system --gid 1001 subject-broker \
    && useradd --system --uid 1001 --gid 1001 --home /app subject-broker
USER subject-broker

EXPOSE 8080
CMD ["python", "-m", "scout_subject_broker"]
