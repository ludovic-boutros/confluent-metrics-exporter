# Use Python 3.11 slim image for smaller size
FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Install dependencies first (for better layer caching)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code
COPY src/ ./src/
COPY metrics_exporter.py .

# Copy example config (user will mount their actual config)
COPY config/config.example.yaml ./config/config.example.yaml

# Create output directory with proper permissions
RUN mkdir -p /app/output

# Create non-root user for security
RUN useradd -m -u 1000 exporter && \
    chown -R exporter:exporter /app

# Switch to non-root user
USER exporter

# Set environment variable to prevent Python from buffering output
ENV PYTHONUNBUFFERED=1

# Run the metrics exporter
CMD ["python", "metrics_exporter.py"]
