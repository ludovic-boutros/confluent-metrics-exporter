#!/bin/bash
# Run script for metrics-exporter container
# Works with both Docker and Podman

set -e

# Detect container runtime (docker or podman)
if command -v podman &> /dev/null; then
    CONTAINER_CMD="podman"
elif command -v docker &> /dev/null; then
    CONTAINER_CMD="docker"
else
    echo "Error: Neither docker nor podman found. Please install one of them."
    exit 1
fi

IMAGE_NAME="confluent-metrics-exporter"
IMAGE_TAG="latest"

# Check if required files exist
if [ ! -f "config/config.yaml" ]; then
    echo "Error: config/config.yaml not found!"
    echo "Please copy config/config.example.yaml to config/config.yaml and configure it."
    exit 1
fi

if [ ! -f ".env" ]; then
    echo "Error: .env file not found!"
    echo "Please copy .env.example to .env and add your API credentials."
    exit 1
fi

# Create output directory if it doesn't exist
mkdir -p output

# Get the current user's UID and GID
USER_ID=$(id -u)
GROUP_ID=$(id -g)

echo "Running metrics-exporter using $CONTAINER_CMD..."
echo "Image: ${IMAGE_NAME}:${IMAGE_TAG}"
echo "Running as UID:GID = ${USER_ID}:${GROUP_ID}"
echo ""

# Run container with volume mounts and host user's UID/GID
$CONTAINER_CMD run --rm \
    --user "${USER_ID}:${GROUP_ID}" \
    -v "$(pwd)/output:/app/output" \
    -v "$(pwd)/config/config.yaml:/app/config/config.yaml:ro" \
    -v "$(pwd)/.env:/app/.env:ro" \
    "${IMAGE_NAME}:${IMAGE_TAG}"

echo ""
echo "Export completed!"
echo "Check output directory for CSV files: ./output/"
