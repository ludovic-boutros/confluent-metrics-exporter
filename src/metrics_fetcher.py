"""
Metrics fetcher for querying Confluent Cloud Metrics API.
"""

from datetime import datetime, timedelta
from typing import Dict, List, Any, Optional
from dateutil import tz

from .api_client import ConfluentCloudAPIClient, RateLimitError
from .utils.logger import get_logger
from .utils.retry_handler import (
    RateLimiter,
    create_retry_decorator,
    RetryableError
)

logger = get_logger()


class MetricsFetcher:
    """
    Fetches metrics from Confluent Cloud Metrics API.

    Handles query construction, pagination, and metric discovery.
    """

    def __init__(
        self,
        api_client: ConfluentCloudAPIClient,
        rate_limiter: Optional[RateLimiter] = None
    ):
        """
        Initialize metrics fetcher.

        Args:
            api_client: Configured API client
            rate_limiter: Optional rate limiter
        """
        self.api_client = api_client
        self.rate_limiter = rate_limiter or RateLimiter()
        self.retry_decorator = create_retry_decorator()

    def discover_record_metrics(self, dataset: str = "cloud") -> List[str]:
        """
        Discover record-related metrics from the descriptors endpoint.

        Args:
            dataset: Dataset name

        Returns:
            List of metric names related to records
        """
        logger.info("Discovering record-related metrics...")

        try:
            # Fetch all metric descriptors
            all_metrics = []
            page_token = None

            while True:
                self.rate_limiter.wait_if_needed()

                response = self.api_client.get_metric_descriptors(
                    dataset=dataset,
                    page_token=page_token
                )

                # Extract metric names
                metrics = response.get('data', [])
                all_metrics.extend(metrics)

                # Check for more pages
                pagination = response.get('meta', {}).get('pagination', {})
                page_token = pagination.get('next_page_token')

                if not page_token:
                    break

            # Filter for record-related metrics that work with metric.topic
            record_metrics = []
            for metric in all_metrics:
                metric_name = metric.get('name', '')
                metric_desc = metric.get('description', '').lower()

                # Only include Kafka server metrics (not Connect, not ksqlDB)
                if not metric_name.startswith('io.confluent.kafka.server/'):
                    logger.debug(f"Skipping non-server metric: {metric_name}")
                    continue

                # Check if metric has 'topic' label
                labels = metric.get('labels', [])
                has_topic_label = any(
                    label.get('key') == 'topic'
                    for label in labels
                )

                if not has_topic_label:
                    logger.debug(f"Skipping {metric_name} - no topic label")
                    continue

                # Look for record-related patterns
                if 'record' in metric_name.lower() or 'record' in metric_desc:
                    record_metrics.append(metric_name)
                    logger.info(f"Discovered record metric: {metric_name}")

            if not record_metrics:
                logger.warning("No record-related metrics found with topic label")
            else:
                logger.info(f"Discovered {len(record_metrics)} record-related metrics with topic label")

            return record_metrics

        except Exception as e:
            logger.warning(f"Failed to discover record metrics: {e}")
            return []

    def fetch_all_metrics(
        self,
        cluster_id: str,
        metrics_list: List[Dict[str, Any]],
        time_range_config: Dict[str, Any],
        dataset: str = "cloud"
    ) -> Dict[str, List[Dict[str, Any]]]:
        """
        Fetch all configured metrics for a cluster.

        Args:
            cluster_id: Kafka cluster ID
            metrics_list: List of metric configurations
            time_range_config: Time range configuration
            dataset: Dataset name

        Returns:
            Dictionary mapping metric names to their data points
        """
        logger.info(f"Fetching metrics for cluster: {cluster_id}")

        # Calculate time range
        days = time_range_config.get('days', 7)
        granularity = time_range_config.get('granularity', 'PT1H')
        interval = self._calculate_time_range(days)

        logger.info(f"Time range: {interval}, Granularity: {granularity}")

        results = {}

        for metric_config in metrics_list:
            metric_name = metric_config['name']
            logger.info(f"Fetching metric: {metric_name}")

            try:
                data_points = self._fetch_metric(
                    metric_name=metric_name,
                    cluster_id=cluster_id,
                    interval=interval,
                    granularity=granularity,
                    dataset=dataset
                )

                results[metric_name] = data_points
                logger.info(f"Fetched {len(data_points)} data points for {metric_name}")

            except Exception as e:
                error_msg = str(e)
                if '400' in error_msg or 'Bad Request' in error_msg:
                    logger.error(
                        f"Query failed for {metric_name}: This metric may not support "
                        f"grouping by 'metric.topic'. Error: {e}"
                    )
                else:
                    logger.error(f"Failed to fetch metric {metric_name}: {e}")
                results[metric_name] = []

        return results

    def _fetch_metric(
        self,
        metric_name: str,
        cluster_id: str,
        interval: str,
        granularity: str,
        dataset: str
    ) -> List[Dict[str, Any]]:
        """
        Fetch a single metric with pagination.

        Args:
            metric_name: Metric name
            cluster_id: Cluster ID
            interval: Time interval in ISO 8601 format
            granularity: Data granularity
            dataset: Dataset name

        Returns:
            List of data points
        """
        query_payload = self._build_query(
            metric_name=metric_name,
            cluster_id=cluster_id,
            interval=interval,
            granularity=granularity
        )

        return self._fetch_with_pagination(dataset, query_payload)

    def _build_query(
        self,
        metric_name: str,
        cluster_id: str,
        interval: str,
        granularity: str
    ) -> Dict[str, Any]:
        """
        Build API query payload.

        Args:
            metric_name: Metric name
            cluster_id: Cluster ID
            interval: Time interval
            granularity: Data granularity

        Returns:
            Query payload dictionary
        """
        return {
            "aggregations": [
                {
                    "metric": metric_name
                    # Omit "agg" to let API auto-select
                }
            ],
            "filter": {
                "field": "resource.kafka.id",
                "op": "EQ",
                "value": cluster_id
            },
            "group_by": ["metric.topic"],
            "granularity": granularity,
            "intervals": [interval]
        }

    def _fetch_with_pagination(
        self,
        dataset: str,
        query_payload: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """
        Fetch data with pagination support.

        Args:
            dataset: Dataset name
            query_payload: Query payload

        Returns:
            List of all data points across pages
        """
        all_data = []
        page_token = None
        page_num = 1

        while True:
            self.rate_limiter.wait_if_needed()

            try:
                # Use retry decorator
                @self.retry_decorator
                def fetch_page():
                    try:
                        return self.api_client.query_metrics(
                            dataset=dataset,
                            query_payload=query_payload,
                            page_token=page_token
                        )
                    except RateLimitError as e:
                        # Convert to RetryableError for retry decorator
                        raise RetryableError(str(e))

                response = fetch_page()

                # Extract data points
                data = response.get('data', [])
                all_data.extend(data)

                logger.debug(f"Page {page_num}: fetched {len(data)} data points")

                # Check for next page
                pagination = response.get('meta', {}).get('pagination', {})
                page_token = pagination.get('next_page_token')

                if not page_token:
                    break

                page_num += 1

            except Exception as e:
                logger.error(f"Error fetching page {page_num}: {e}")
                raise

        return all_data

    def _calculate_time_range(self, days: int) -> str:
        """
        Calculate time range interval in ISO 8601 format.

        Accounts for 5-minute data latency.

        Args:
            days: Number of days to fetch

        Returns:
            ISO 8601 interval string (e.g., "2026-01-08T00:00:00Z/P7D")
        """
        # Use UTC timezone
        now = datetime.now(tz.UTC)

        # Account for 5-minute data latency
        end_time = now - timedelta(minutes=5)

        # Calculate start time
        start_time = end_time - timedelta(days=days)

        # Format as ISO 8601 interval
        # Using duration format: start/P{days}D
        start_str = start_time.strftime('%Y-%m-%dT%H:%M:%S.000Z')
        interval = f"{start_str}/P{days}D"

        return interval
