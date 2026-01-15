"""
Main entry point for Confluent Cloud Metrics Exporter.
"""

import sys
from datetime import datetime
from typing import Dict, Any

from .config_loader import load_config, get_logging_config, ConfigurationError
from .utils.logger import setup_logger, get_logger
from .utils.retry_handler import RateLimiter
from .api_client import (
    ConfluentCloudAPIClient,
    AuthenticationError,
    AuthorizationError
)
from .metrics_fetcher import MetricsFetcher
from .data_processor import DataProcessor
from .csv_exporter import CSVExporter


def main():
    """Main execution function."""

    # Initial logger setup (will be reconfigured after loading config)
    logger = setup_logger()

    try:
        # Load configuration
        logger.info("Loading configuration...")
        config = load_config()

        # Reconfigure logger with config settings
        logging_config = get_logging_config(config)
        logger = setup_logger(
            level=logging_config['level'],
            log_file=logging_config.get('log_file'),
            console=logging_config['console']
        )

        logger.info("=" * 60)
        logger.info("Confluent Cloud Metrics Exporter")
        logger.info("=" * 60)

        # Extract configuration sections
        cc_config = config['confluent_cloud']
        metrics_config = config['metrics']
        processing_config = config['processing']
        export_config = config['export']

        cluster_id = cc_config['cluster_id']
        dataset = cc_config['dataset']

        logger.info(f"Cluster ID: {cluster_id}")
        logger.info(f"Dataset: {dataset}")

        # Initialize API client
        logger.info("Initializing API client...")
        api_client_config = config.get('api_client', {})

        api_client = ConfluentCloudAPIClient(
            api_key=cc_config['api_key'],
            api_secret=cc_config['api_secret'],
            endpoint=cc_config['api_endpoint'],
            timeout=api_client_config.get('timeout', 30),
            verify_ssl=api_client_config.get('verify_ssl', True)
        )

        # Initialize rate limiter
        rate_limit_config = api_client_config.get('rate_limit', {})
        rate_limiter = RateLimiter(
            max_requests_per_minute=rate_limit_config.get('max_requests_per_minute', 250)
        )

        # Initialize metrics fetcher
        logger.info("Initializing metrics fetcher...")
        fetcher = MetricsFetcher(api_client, rate_limiter)

        # Discover record metrics
        logger.info("Discovering record-related metrics...")
        record_metrics = fetcher.discover_record_metrics(dataset)

        # Combine configured metrics with discovered record metrics
        metrics_list = metrics_config['metrics_list'].copy()

        for record_metric in record_metrics:
            # Check if not already in the list
            if not any(m['name'] == record_metric for m in metrics_list):
                metrics_list.append({
                    'name': record_metric,
                    'description': 'Record metric (auto-discovered)'
                })

        logger.info(f"Total metrics to fetch: {len(metrics_list)}")

        # Fetch metrics
        logger.info("Fetching metrics data...")
        try:
            metrics_data = fetcher.fetch_all_metrics(
                cluster_id=cluster_id,
                metrics_list=metrics_list,
                time_range_config=metrics_config['time_range'],
                dataset=dataset
            )
        except Exception as e:
            logger.error(f"Failed to fetch metrics: {e}")
            return 1

        # Filter out metrics with no data
        metrics_data = {k: v for k, v in metrics_data.items() if v}

        # Check if we got any data
        total_data_points = sum(len(data) for data in metrics_data.values())
        if total_data_points == 0:
            logger.error(
                "No data retrieved. Possible reasons:\n"
                "  - Cluster ID is incorrect\n"
                "  - No data available for the specified time range\n"
                "  - API key doesn't have access to the cluster\n"
                "  - Cluster has no activity/topics"
            )
            return 1

        logger.info(f"Retrieved {total_data_points} total data points from {len(metrics_data)} metrics")

        # Process data
        logger.info("Processing metrics data...")
        processor = DataProcessor()

        processed_df = processor.process_all_metrics(
            metrics_data=metrics_data,
            aggregations=processing_config['aggregations'],
            granularity=metrics_config['time_range'].get('granularity', 'PT1H')
        )

        if processed_df.empty:
            logger.error("Failed to process metrics data")
            return 1

        # Get summary statistics
        summary = processor.get_summary_statistics(processed_df)
        logger.info(f"Processed {summary['total_topics']} topics")

        # Export to CSV
        logger.info("Exporting to CSV...")
        exporter = CSVExporter(export_config)

        # Prepare metadata
        metadata = {
            'generated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'cluster_id': cluster_id,
            'time_range': f"{metrics_config['time_range']['days']} days",
            'granularity': metrics_config['time_range'].get('granularity', 'PT1H'),
            'aggregations': ', '.join(processing_config['aggregations']),
            'total_topics': summary['total_topics'],
            'total_metrics': len(metrics_list)
        }

        output_path = exporter.export(
            df=processed_df,
            cluster_id=cluster_id,
            metadata=metadata
        )

        if output_path:
            logger.info("=" * 60)
            logger.info("Export completed successfully!")
            logger.info(f"Output file: {output_path}")
            logger.info(f"Topics: {summary['total_topics']}")
            logger.info(f"Metrics: {len(metrics_list)}")
            logger.info("=" * 60)
        else:
            logger.error("Export failed")
            return 1

        # Close API client
        api_client.close()

        return 0

    except ConfigurationError as e:
        logger.error(f"Configuration error: {e}")
        return 1

    except AuthenticationError as e:
        logger.error(f"Authentication error: {e}")
        return 1

    except AuthorizationError as e:
        logger.error(f"Authorization error: {e}")
        return 1

    except KeyboardInterrupt:
        logger.warning("Interrupted by user")
        return 130

    except Exception as e:
        logger.error(f"Unexpected error: {e}", exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
