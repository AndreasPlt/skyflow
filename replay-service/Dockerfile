# syntax=docker/dockerfile:1

FROM python:3.11-slim-bookworm

# System dependencies (e.g., curl for healthcheck)
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

# Set environment variables for uv
ENV UV_NO_DEV=1

# Set working directory
WORKDIR /app

# Install uv
RUN pip install uv

# Copy only necessary files for dependency resolution
COPY pyproject.toml uv.lock ./

# Copy the application code
COPY app/ ./app/

# Install dependencies using uv
RUN uv sync --locked

# Expose the port FastAPI runs on
EXPOSE 8000

# Healthcheck to ensure the service is responsive
HEALTHCHECK --interval=30s --timeout=30s --start-period=5s --retries=3 \
  CMD curl -f http://localhost:8000/health || exit 1

# Command to run the FastAPI application using uvicorn
CMD ["uv", "run", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
