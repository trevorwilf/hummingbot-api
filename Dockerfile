# The images this build starts from. scripts/build_image.sh gives the digest of each; without one the tag alone counts.
ARG UV_DIGEST=""
ARG BUILDER_DIGEST=""
ARG RUNTIME_DIGEST=""

# Pinned for reproducible builds (the version uv.lock was written with); bump deliberately.
FROM ghcr.io/astral-sh/uv:0.9.28${UV_DIGEST:+@$UV_DIGEST} AS uv

# Stage 1: Builder stage
FROM python:3.12-slim-bookworm${BUILDER_DIGEST:+@$BUILDER_DIGEST} AS builder

# Install build dependencies (a safety net for any dependency without a prebuilt wheel
# for this interpreter/arch; the PyPI `ta-lib`/`TA-Lib` wheel bundles the TA-Lib C library
# for Linux, so no separate system libta-lib package is needed here).
RUN apt-get update && \
    apt-get install -y python3-dev gcc g++ build-essential && \
    rm -rf /var/lib/apt/lists/*

COPY --from=uv /uv /usr/local/bin/uv

# Use the image's own system python, not one uv would download: a downloaded standalone
# interpreter lives outside what the release stage copies below, which would leave
# .venv/bin/python a broken symlink once this builder stage is discarded.
ENV UV_PYTHON_PREFERENCE=only-system
# Precompile .pyc files at install time for faster container start-up.
ENV UV_COMPILE_BYTECODE=1

# Matches the runtime stage's WORKDIR below: the venv's console-script shebangs embed
# this absolute path, so builder and runtime must agree on it for the copied scripts
# (uvicorn, etc.) to resolve their interpreter after the copy.
WORKDIR /hummingbot-api

# Copy only the dependency manifests first (for better layer caching)
COPY pyproject.toml uv.lock .python-version .
# The owner's engine: pyproject.toml and uv.lock name the wheel in this folder (vendor/README.md).
COPY vendor ./vendor
RUN uv sync --locked --no-dev

# Stage 2: Runtime stage
FROM python:3.12-slim-bookworm${RUNTIME_DIGEST:+@$RUNTIME_DIGEST}

# Install only runtime dependencies, and the security updates that the base image does not have yet
RUN apt-get update && \
    apt-get upgrade -y && \
    apt-get install -y --no-install-recommends \
    libusb-1.0-0 \
    && rm -rf /var/lib/apt/lists/*

# Copy the uv-managed venv from builder
COPY --from=builder /hummingbot-api/.venv /hummingbot-api/.venv

# Set the working directory
WORKDIR /hummingbot-api

# Copy only necessary application files
# alembic.ini + alembic/ MUST ship in the image (CDX-013/CDX-R01): the migrate
# service runs `bash scripts/run-migrations.sh` (see below), which needs alembic.ini
# and alembic/versions present, and the API's own startup schema check imports the
# scaffold — without these the whole migration mechanism is inert in production.
COPY main.py version.py config.py deps.py alembic.ini ./
COPY alembic ./alembic
# scripts/run-migrations.sh is the migrate init container's entrypoint. It ships in the image
# so it stays versioned with the alembic revisions above (CDX-013): the stack's migrate
# service runs `bash scripts/run-migrations.sh`, which adopts a legacy DB (stamp baseline)
# before upgrading, and is a plain `upgrade head` for fresh or already-tracked databases.
COPY scripts ./scripts
COPY models ./models
COPY routers ./routers
COPY services ./services
COPY utils ./utils
COPY database ./database
COPY bots/controllers ./bots/controllers
COPY bots/scripts ./bots/scripts
# Which engine this image has; scripts/build_image.sh compares it with the labels of the image.
COPY vendor/ENGINE.json ./vendor/ENGINE.json

# Create necessary directories
RUN --network=none mkdir -p bots/instances bots/conf bots/credentials bots/data bots/archived

# Expose port
EXPOSE 8000

# Put the uv-managed venv on PATH so non-login shells (e.g. `docker exec`) find its
# python + console scripts without activating it.
ENV PATH="/hummingbot-api/.venv/bin:$PATH"

# Run the application
ENTRYPOINT ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
