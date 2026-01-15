#!/bin/bash
################################################################################
# Confluent Cloud Metrics API - Connection Test Script
#
# This script tests connectivity to the Confluent Cloud Metrics API using
# credentials from the .env file.
################################################################################

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}============================================================${NC}"
echo -e "${BLUE}Confluent Cloud Metrics API - Connection Test${NC}"
echo -e "${BLUE}============================================================${NC}"
echo ""

# Check if .env file exists
if [ ! -f .env ]; then
    echo -e "${RED}ERROR: .env file not found${NC}"
    echo "Please create a .env file with your credentials:"
    echo "  cp .env.example .env"
    echo "  # Edit .env and add your CONFLUENT_API_KEY and CONFLUENT_API_SECRET"
    exit 1
fi

# Load environment variables from .env
echo -e "${YELLOW}Loading credentials from .env file...${NC}"
export $(cat .env | grep -v '^#' | xargs)

# Check if credentials are set
if [ -z "$CONFLUENT_API_KEY" ] || [ -z "$CONFLUENT_API_SECRET" ]; then
    echo -e "${RED}ERROR: Credentials not found in .env file${NC}"
    echo "Please ensure your .env file contains:"
    echo "  CONFLUENT_API_KEY=your-api-key"
    echo "  CONFLUENT_API_SECRET=your-api-secret"
    exit 1
fi

echo -e "${GREEN}✓ Credentials loaded${NC}"
echo "  API Key: ${CONFLUENT_API_KEY:0:8}..."
echo ""

# Test API endpoint
API_ENDPOINT="https://api.telemetry.confluent.cloud"
TEST_URL="${API_ENDPOINT}/v2/metrics/cloud/descriptors/metrics?page_size=1"

echo -e "${YELLOW}Testing connection to: ${API_ENDPOINT}${NC}"
echo ""

# Make API request
HTTP_CODE=$(curl -s -w "%{http_code}" -o /tmp/cc_metrics_test.json \
    -u "${CONFLUENT_API_KEY}:${CONFLUENT_API_SECRET}" \
    -H "Content-Type: application/json" \
    "${TEST_URL}")

echo "HTTP Status Code: ${HTTP_CODE}"
echo ""

# Check response
if [ "$HTTP_CODE" -eq 200 ]; then
    echo -e "${GREEN}============================================================${NC}"
    echo -e "${GREEN}✓ SUCCESS - Connection test passed!${NC}"
    echo -e "${GREEN}============================================================${NC}"
    echo ""
    echo "Your API credentials are valid and working."

    # Show sample of response
    if command -v jq &> /dev/null; then
        echo ""
        echo "Sample metric from response:"
        jq -r '.data[0] | "  Name: \(.name)\n  Type: \(.type)\n  Description: \(.description)"' /tmp/cc_metrics_test.json 2>/dev/null || true
    fi

    # Clean up
    rm -f /tmp/cc_metrics_test.json

    exit 0

elif [ "$HTTP_CODE" -eq 401 ]; then
    echo -e "${RED}============================================================${NC}"
    echo -e "${RED}✗ AUTHENTICATION FAILED (401)${NC}"
    echo -e "${RED}============================================================${NC}"
    echo ""
    echo "Your API credentials are invalid or incorrect."
    echo ""
    echo "Possible issues:"
    echo "  1. API key or secret is incorrect"
    echo "  2. You're using a Cluster API Key instead of Cloud API Key"
    echo "  3. API key has been revoked or expired"
    echo ""
    echo "To fix:"
    echo "  1. Go to Confluent Cloud Console"
    echo "  2. Navigate to: Cloud resources → API Keys"
    echo "  3. Create a new API key with 'Cloud' scope (not Cluster scope)"
    echo "  4. Update your .env file with the new credentials"

    rm -f /tmp/cc_metrics_test.json
    exit 1

elif [ "$HTTP_CODE" -eq 403 ]; then
    echo -e "${RED}============================================================${NC}"
    echo -e "${RED}✗ AUTHORIZATION FAILED (403)${NC}"
    echo -e "${RED}============================================================${NC}"
    echo ""
    echo "Your credentials are valid but don't have proper permissions."
    echo ""
    echo "Possible issues:"
    echo "  1. API key doesn't have MetricsViewer role"
    echo "  2. API key is not authorized for this resource"
    echo ""
    echo "To fix:"
    echo "  1. Check API key permissions in Confluent Cloud Console"
    echo "  2. Ensure the key has appropriate access"

    rm -f /tmp/cc_metrics_test.json
    exit 1

elif [ "$HTTP_CODE" -eq 429 ]; then
    echo -e "${YELLOW}============================================================${NC}"
    echo -e "${YELLOW}⚠ RATE LIMIT EXCEEDED (429)${NC}"
    echo -e "${YELLOW}============================================================${NC}"
    echo ""
    echo "You've hit the API rate limit."
    echo "Wait a minute and try again."

    rm -f /tmp/cc_metrics_test.json
    exit 1

elif [ "$HTTP_CODE" -eq 000 ]; then
    echo -e "${RED}============================================================${NC}"
    echo -e "${RED}✗ CONNECTION FAILED${NC}"
    echo -e "${RED}============================================================${NC}"
    echo ""
    echo "Could not connect to the API endpoint."
    echo ""
    echo "Possible issues:"
    echo "  1. No internet connection"
    echo "  2. Firewall blocking HTTPS to api.telemetry.confluent.cloud"
    echo "  3. DNS resolution issues"
    echo ""
    echo "To troubleshoot:"
    echo "  1. Check your internet connection"
    echo "  2. Try: curl -I https://api.telemetry.confluent.cloud"
    echo "  3. Check firewall/proxy settings"

    rm -f /tmp/cc_metrics_test.json
    exit 1

else
    echo -e "${RED}============================================================${NC}"
    echo -e "${RED}✗ UNEXPECTED ERROR (HTTP ${HTTP_CODE})${NC}"
    echo -e "${RED}============================================================${NC}"
    echo ""
    echo "Response saved to: /tmp/cc_metrics_test.json"
    echo ""
    if [ -f /tmp/cc_metrics_test.json ]; then
        echo "Response body:"
        cat /tmp/cc_metrics_test.json
        echo ""
    fi

    exit 1
fi
