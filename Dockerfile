FROM python:3.15-slim AS build

RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
COPY factory_gateway/ /build/factory_gateway/
COPY pyproject.toml requirements.txt /build/
RUN pip install --no-cache-dir -r /build/requirements.txt /build

FROM python:3.15-slim AS prod

COPY --from=build /opt/venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1
WORKDIR /app

# Non-root; the pod also sets runAsNonRoot and a read-only root filesystem.
USER 65532:65532
EXPOSE 8000 9090
CMD ["python", "-m", "factory_gateway"]

# Lint, type check and tests, on the Python the image runs.
FROM prod AS dev
USER root
COPY requirements-dev.txt /tmp/requirements-dev.txt
RUN pip install --no-cache-dir -r /tmp/requirements-dev.txt
COPY pyproject.toml /app/
COPY factory_gateway/ /app/factory_gateway/
COPY tests/ /app/tests/
ENV HOME=/tmp \
    PYTHONDONTWRITEBYTECODE=1
USER 65532:65532
CMD ["python", "-m", "pytest", "-p", "no:cacheprovider"]
