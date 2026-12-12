FROM ghcr.io/astral-sh/uv:0.13.14 AS uv
FROM python:3.12.12-slim-bookworm AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/agentinfra
WORKDIR /src
COPY pyproject.toml uv.lock README.md ./
COPY agentinfra/ agentinfra/
RUN uv sync --locked --no-dev --no-editable

FROM python:3.12.12-slim-bookworm AS runtime
COPY --from=build /opt/agentinfra /opt/agentinfra
ENV PATH="/opt/agentinfra/bin:$PATH" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001:10001
ENTRYPOINT ["agentinfra"]

FROM runtime AS integration
COPY tests/aws_fault_worker.py /tests/aws_fault_worker.py
ENTRYPOINT ["python", "/tests/aws_fault_worker.py"]
