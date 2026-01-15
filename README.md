# Confluent Cloud Metrics Exporter

A Python tool to export Kafka topic statistics from Confluent Cloud Metrics API to CSV format. Retrieves throughput, storage size, and record count metrics over a 7-day period with hourly aggregations (max, median, mean).

## Features

- Fetch metrics for all topics in a Confluent Cloud Kafka cluster
- Support for multiple metric types:
  - Throughput (received/sent bytes)
  - Storage size (retained bytes)
  - Record counts (auto-discovered)
- Configurable time ranges and aggregations
- Automatic retry with exponential backoff
- Rate limiting to respect API limits
- CSV export with metadata headers
- Comprehensive error handling

## Prerequisites

- Python 3.8 or higher
- Confluent Cloud account
- Cloud API Key (not Cluster API Key)
- Access to Kafka cluster metrics

## Installation

### 1. Clone or download this project

```bash
cd /path/to/metrics-exporter
```

### 2. Create virtual environment

```bash
python3 -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

## Configuration

### 1. Create environment file

Copy the example environment file and add your credentials:

```bash
cp .env.example .env
```

Edit `.env` and set your Confluent Cloud API credentials:

```bash
CONFLUENT_API_KEY=your-api-key-here
CONFLUENT_API_SECRET=your-api-secret-here
```

**How to create Cloud API Keys:**

1. Go to Confluent Cloud Console
2. Navigate to: Cloud resources → API Keys
3. Click "Add key" and select "Cloud" scope
4. Save the key and secret

### 2. Create configuration file

Copy the example configuration:

```bash
cp config/config.example.yaml config/config.yaml
```

Edit `config/config.yaml` and set your cluster ID:

```yaml
confluent_cloud:
  cluster_id: "lkc-xxxxx"  # Replace with your cluster ID
```

**How to find your cluster ID:**

1. Go to Confluent Cloud Console
2. Navigate to your Kafka cluster
3. Click on "Cluster Settings"
4. Copy the "Cluster ID" (format: lkc-xxxxx)

## Usage

### Basic Usage

Run the exporter with default settings:

```bash
python metrics_exporter.py
```

Or, if you made it executable:

```bash
./metrics_exporter.py
```

Advanced: You can also use Python's module syntax:

```bash
python -m src.main
```

### Docker/Podman Usage

If you prefer to run the exporter in a container without installing Python locally, you can use Docker or Podman.

#### Prerequisites

- Docker **OR** Podman installed

#### Setup

1. **Ensure configuration files exist:**

```bash
# Create .env file with credentials
cp .env.example .env
# Edit .env and add your API credentials

# Create config file with cluster ID
cp config/config.example.yaml config/config.yaml
# Edit config/config.yaml and set your cluster_id
```

2. **Build the container image:**

```bash
./build.sh
```

The script will automatically detect whether you have Docker or Podman installed and use the appropriate command.

#### Running the Container

Simply run:

```bash
./run.sh
```

The script will:
- Detect Docker or Podman automatically
- Validate that required config files exist
- Create the output directory if needed
- Mount volumes correctly
- Run the exporter and remove the container when done

**What happens:**
- Container starts and mounts `./output`, `config/config.yaml`, and `.env`
- Metrics are fetched and processed
- CSV file is written to `./output` directory on your host
- Container exits and is removed automatically

#### Manual Container Commands

If you prefer to run manually:

**With Docker:**
```bash
docker build -t confluent-metrics-exporter:latest .
docker run --rm \
  --user "$(id -u):$(id -g)" \
  -v "$(pwd)/output:/app/output" \
  -v "$(pwd)/config/config.yaml:/app/config/config.yaml:ro" \
  -v "$(pwd)/.env:/app/.env:ro" \
  confluent-metrics-exporter:latest
```

**With Podman:**
```bash
podman build -t confluent-metrics-exporter:latest .
podman run --rm \
  --user "$(id -u):$(id -g)" \
  -v "$(pwd)/output:/app/output" \
  -v "$(pwd)/config/config.yaml:/app/config/config.yaml:ro" \
  -v "$(pwd)/.env:/app/.env:ro" \
  confluent-metrics-exporter:latest
```

**Note:** The `--user "$(id -u):$(id -g)"` flag runs the container with your host user's UID/GID, ensuring output files are owned by you and avoiding permission issues.

#### Viewing Logs

Logs are printed to stdout. To save logs to a file:

```bash
./run.sh | tee metrics-export.log
```

#### Scheduling with Containers

**Using cron:**

```bash
# Run daily at 2 AM
0 2 * * * cd /path/to/metrics-exporter && ./run.sh
```

**Note:** The output files will appear in `./output/` on your host machine with the same filenames as non-container usage.

### Output

The tool will:

1. Discover available record metrics
2. Fetch metrics for all topics over 7 days
3. Compute max, median, and mean aggregations
4. Export to CSV in the `output/` directory

Example output file: `output/kafka_metrics_lkc-xxxxx_20260115_143000.csv`

### CSV Format

The exported CSV includes:

- Metadata header with generation info
- One row per topic
- Columns for each metric × aggregation combination

Example:

```csv
# Confluent Cloud Metrics Export
# Generated: 2026-01-15 14:30:00
# Cluster ID: lkc-xxxxx
# Time Range: 7 days
# Aggregations: max, median, mean
# Total Topics: 25
#
topic,received_bytes_max,received_bytes_median,received_bytes_mean,sent_bytes_max,...
orders,1234567890,987654321,900000000,2345678901,...
customers,2345678901,1876543210,1800000000,3456789012,...
```

## Configuration Options

### Time Range

Adjust the time period in `config/config.yaml`:

```yaml
metrics:
  time_range:
    days: 7              # Number of days (default: 7)
    granularity: "PT1H"  # Hourly data points
```

### Aggregations

Configure which statistics to compute:

```yaml
processing:
  aggregations:
    - "max"     # Maximum value
    - "median"  # Median value
    - "mean"    # Average value
    # - "min"   # Minimum value (optional)
    # - "sum"   # Total sum (optional)
```

### Metrics

Add or remove metrics to fetch:

```yaml
metrics:
  metrics_list:
    - name: "io.confluent.kafka.server/received_bytes"
      description: "Bytes received"
    - name: "io.confluent.kafka.server/sent_bytes"
      description: "Bytes sent"
    # Add more metrics here
```

### Logging

Adjust logging level:

```yaml
logging:
  level: "INFO"  # DEBUG, INFO, WARNING, ERROR, CRITICAL
  file: "metrics_exporter.log"  # Optional log file
  console: true
```

## Troubleshooting

### Authentication Failed (401)

**Problem:** `Authentication failed. Check CONFLUENT_API_KEY and CONFLUENT_API_SECRET`

**Solutions:**
- Verify credentials in `.env` file
- Ensure you're using a **Cloud API Key** (not Cluster API Key)
- Check for typos or extra spaces in credentials
- Regenerate API key if needed

### Authorization Failed (403)

**Problem:** `Authorization failed: Access denied`

**Solutions:**
- Verify cluster ID is correct
- Ensure API key has access to the cluster
- Check cluster exists and is active
- Verify API key permissions in Confluent Cloud Console

### No Data Retrieved

**Problem:** `No data retrieved`

**Solutions:**
- Verify cluster has topics with activity
- Check time range has data (try shorter period)
- Ensure cluster is not brand new (wait a few minutes)
- Verify cluster is producing/consuming messages

### Rate Limit Exceeded (429)

**Problem:** `Rate limit exceeded`

**Solution:** The tool automatically handles rate limits with exponential backoff. If you see many rate limit warnings:
- Reduce `max_requests_per_minute` in config
- Wait a few minutes between runs
- Consider fetching fewer metrics

### Connection Errors

**Problem:** Network or timeout errors

**Solutions:**
- Check internet connection
- Verify firewall allows HTTPS to api.telemetry.confluent.cloud
- Increase timeout in config:
  ```yaml
  api_client:
    timeout: 60  # Increase from 30 to 60 seconds
  ```

### Empty CSV Output

**Problem:** CSV file is created but has no data rows

**Solutions:**
- Check cluster has topics (not an empty cluster)
- Verify time range contains data
- Look at log messages for specific errors
- Try with DEBUG logging level

### Container Issues (Docker/Podman)

#### Permission Denied on Output Directory

**Problem:** Container cannot write to `./output` directory

**Solution:**

The `run.sh` script automatically runs the container with your host user's UID/GID to avoid this issue. If you're running manually or still experiencing permission problems:

```bash
# Option 1: Run with your user's UID/GID (recommended)
docker run --rm \
  --user "$(id -u):$(id -g)" \
  -v "$(pwd)/output:/app/output" \
  [other options...]

# Option 2: Make output directory writable by everyone
chmod 777 output
```

#### Config File Not Found

**Problem:** `FileNotFoundError: config/config.yaml`

**Solution:**
- Ensure `config/config.yaml` exists before running
- Check the file path in run.sh
- Verify you're running from the project root directory

#### Environment Variables Not Loaded

**Problem:** Authentication failed in Docker

**Solution:**
- Ensure `.env` file exists and has correct format
- The run.sh script checks for .env file existence
- Try using `-e` flags to pass env vars directly in manual run
- Verify no extra spaces or quotes in .env values

#### Neither Docker nor Podman Found

**Problem:** `Error: Neither docker nor podman found`

**Solution:**
- Install Docker: https://docs.docker.com/get-docker/
- Or install Podman: https://podman.io/getting-started/installation
- Verify installation: `docker --version` or `podman --version`

## Project Structure

```
metrics-exporter/
├── config/
│   ├── config.yaml           # Your configuration (not tracked)
│   └── config.example.yaml   # Configuration template
├── src/
│   ├── main.py              # Entry point
│   ├── api_client.py        # API communication
│   ├── metrics_fetcher.py   # Query construction
│   ├── data_processor.py    # Data aggregation
│   ├── csv_exporter.py      # CSV export
│   ├── config_loader.py     # Configuration management
│   └── utils/
│       ├── logger.py        # Logging setup
│       └── retry_handler.py # Retry logic
├── output/                   # Generated CSV files
├── requirements.txt
├── .env                      # Your credentials (not tracked)
├── .env.example
└── README.md
```

## Advanced Usage

### Custom Metrics

To fetch additional metrics:

1. Find available metrics at: https://api.telemetry.confluent.cloud/docs/descriptors
2. Add to `config/config.yaml`:

```yaml
metrics:
  metrics_list:
    - name: "io.confluent.kafka.server/request_count"
      description: "Total requests"
```

### Multiple Clusters

To export metrics for multiple clusters:

1. Create separate config files: `config/cluster1.yaml`, `config/cluster2.yaml`
2. Run with custom config:

```bash
python metrics_exporter.py
```

(Note: To use different config files, you would need to modify `src/config_loader.py` to accept a config path parameter or use different config file names)

### Scheduling

To run periodically (e.g., daily):

**Using cron (Linux/Mac):**

```bash
# Run daily at 2 AM
0 2 * * * cd /path/to/metrics-exporter && source venv/bin/activate && python metrics_exporter.py
```

**Using Task Scheduler (Windows):**

Create a scheduled task that runs:
```
C:\path\to\metrics-exporter\venv\Scripts\python.exe C:\path\to\metrics-exporter\metrics_exporter.py
```

## API Rate Limits

The Confluent Cloud Metrics API has the following limits:

- **Global:** 300 requests per minute per IP
- **Export endpoint:** 160 requests per resource per hour per principal

This tool defaults to 250 requests/minute for safety. Adjust in config if needed.

## Data Retention

Confluent Cloud retains metrics data for approximately 30 days. Queries beyond this period may return incomplete or no data.

## Support

For issues related to:

- **This tool:** Check logs with DEBUG level, review troubleshooting section
- **Confluent Cloud API:** See https://docs.confluent.io/cloud/current/monitoring/metrics-api.html
- **API credentials:** Contact Confluent Support

## License

This project is provided as-is for use with Confluent Cloud.

## Contributing

Contributions are welcome! Areas for improvement:

- Async/parallel metric fetching
- Multi-cluster support
- Database export (in addition to CSV)
- Incremental updates
- Progress bars
- Data visualization

## Changelog

### v1.0.0 (2026-01-15)

- Initial release
- Support for throughput, size, and record count metrics
- 7-day period with hourly granularity
- CSV export with max, current, mean aggregations
- Automatic retry and rate limiting
- Record metrics auto-discovery
