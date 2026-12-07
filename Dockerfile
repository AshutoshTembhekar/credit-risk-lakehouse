FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_SYSTEM_PYTHON=1

WORKDIR /app

# Install uv for fast deterministic dependency resolution
RUN pip install --no-cache-dir uv

# Copy dependency definitions first for Docker layer caching
COPY pyproject.toml uv.lock* ./
RUN uv sync --frozen --no-dev || uv pip install --system databricks-connect==19.1.* pytest

# Copy project source, notebooks, tests, and simulator
COPY databricks.yml ./
COPY notebooks/ ./notebooks/
COPY tests/ ./tests/
COPY docs/ ./docs/

CMD ["pytest", "-v"]