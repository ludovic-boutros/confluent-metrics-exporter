#!/bin/bash
# Build script for metrics-exporter container image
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

echo "Building container image using $CONTAINER_CMD..."
echo "Image: ${IMAGE_NAME}:${IMAGE_TAG}"

$CONTAINER_CMD build -t "${IMAGE_NAME}:${IMAGE_TAG}" .

echo ""
echo "Build completed successfully!"
echo "Image: ${IMAGE_NAME}:${IMAGE_TAG}"
echo ""
echo "To run the container, use: ./run.sh"
