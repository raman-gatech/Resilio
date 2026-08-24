FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml README.md alembic.ini ./
COPY alembic ./alembic
COPY src ./src
RUN python -m pip install --upgrade pip && python -m pip install .

RUN useradd --create-home --uid 10001 resilio
USER resilio

EXPOSE 8000

CMD ["python", "-m", "resilio.api"]
