# Declare the build argument before FROM
ARG POSTGRES_VERSION=19

# Use the build argument in FROM
FROM postgres:${POSTGRES_VERSION}

# Copy uv from the official image
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

# The postgres image already supplies libpq for psycopg.
ENV VIRTUAL_ENV=/opt/venv UV_PYTHON_INSTALL_DIR=/opt/python
COPY .python-version /app/
WORKDIR /app
RUN uv venv $VIRTUAL_ENV
ENV PATH="$VIRTUAL_ENV/bin:$PATH"

# Install dependencies using uv
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --frozen --active --no-dev --no-install-project

COPY pyproject.toml uv.lock README.md bootstrap.sh ./
COPY autopg/ autopg/

RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --active --no-dev

RUN chmod +x /app/bootstrap.sh

# Keep the original postgres entrypoint
ENTRYPOINT ["/app/bootstrap.sh"]
