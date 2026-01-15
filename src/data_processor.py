"""
Data processor for metrics aggregation and transformation.
"""

from typing import Dict, List, Any
import pandas as pd
import numpy as np

from .utils.logger import get_logger

logger = get_logger()


class DataProcessor:
    """
    Process and aggregate metrics data.

    Converts API responses to pandas DataFrames and computes statistics.
    """

    def __init__(self):
        """Initialize data processor."""
        pass

    def process_all_metrics(
        self,
        metrics_data: Dict[str, List[Dict[str, Any]]],
        aggregations: List[str],
        granularity: str = "PT1H"
    ) -> pd.DataFrame:
        """
        Process all metrics and combine into a single DataFrame.

        Args:
            metrics_data: Dictionary mapping metric names to data points
            aggregations: List of aggregations to compute (max, median, mean)
            granularity: Time granularity (e.g., PT1H, PT1M) for rate normalization

        Returns:
            Combined DataFrame with all metrics and aggregations
        """
        logger.info("Processing metrics data...")

        # Parse granularity to get seconds for normalization
        granularity_seconds = self._parse_granularity_seconds(granularity)

        # Process each metric separately
        metric_dfs = {}

        for metric_name, data_points in metrics_data.items():
            if not data_points:
                logger.debug(f"No data points for metric: {metric_name}")
                continue

            logger.info(f"Processing metric: {metric_name}")

            # Convert to DataFrame
            df = self.process_response_to_dataframe(data_points, metric_name)

            if df.empty:
                logger.debug(f"Empty DataFrame for metric: {metric_name}")
                continue

            # Compute aggregations
            agg_df = self.compute_aggregations(df, metric_name, aggregations, granularity_seconds)

            metric_dfs[metric_name] = agg_df

        if not metric_dfs:
            logger.error("No metrics data to process")
            return pd.DataFrame()

        # Merge all metrics
        result_df = self.merge_metrics(metric_dfs)

        logger.info(f"Processed data: {len(result_df)} topics, {len(result_df.columns)} columns")

        return result_df

    def process_response_to_dataframe(
        self,
        data_points: List[Dict[str, Any]],
        metric_name: str
    ) -> pd.DataFrame:
        """
        Convert API response data points to DataFrame.

        Args:
            data_points: List of data points from API
            metric_name: Name of the metric

        Returns:
            DataFrame with columns: timestamp, topic, value
        """
        if not data_points:
            return pd.DataFrame()

        # Extract relevant fields
        records = []

        for point in data_points:
            # Extract topic (could be under different keys)
            topic = point.get('metric.topic') or point.get('topic')

            if not topic:
                # Skip points without topic
                continue

            record = {
                'timestamp': point.get('timestamp'),
                'topic': topic,
                'value': point.get('value')
            }

            records.append(record)

        if not records:
            logger.warning(f"No valid records found in data points for {metric_name}")
            return pd.DataFrame()

        df = pd.DataFrame(records)

        # Convert timestamp to datetime
        df['timestamp'] = pd.to_datetime(df['timestamp'])

        # Convert value to numeric, handling any non-numeric values
        df['value'] = pd.to_numeric(df['value'], errors='coerce')

        # Drop rows with null values
        df = df.dropna()

        logger.debug(
            f"Converted {len(data_points)} data points to DataFrame "
            f"with {len(df)} valid records"
        )

        return df

    def compute_aggregations(
        self,
        df: pd.DataFrame,
        metric_name: str,
        aggregations: List[str],
        granularity_seconds: int = 3600
    ) -> pd.DataFrame:
        """
        Compute aggregations per topic.

        Args:
            df: DataFrame with timestamp, topic, value columns
            metric_name: Name of the metric
            aggregations: List of aggregations to compute
            granularity_seconds: Seconds in granularity period for rate normalization

        Returns:
            DataFrame with one row per topic and columns for each aggregation
        """
        if df.empty:
            return pd.DataFrame()

        # Format metric name (remove prefix like io.confluent.kafka.server/)
        short_metric_name = self.format_metric_name(metric_name)

        # Determine if this metric needs rate normalization (bytes/sec or records/sec)
        needs_scaling = any(keyword in metric_name.lower()
                           for keyword in ['sent_bytes', 'received_bytes', 'sent_records', 'received_records'])

        # Scale values if needed (divide by granularity seconds to get rate)
        if needs_scaling:
            df = df.copy()
            df['value'] = df['value'] / granularity_seconds
            logger.debug(f"Scaled {metric_name} by dividing by {granularity_seconds} seconds")

        # Group by topic and compute aggregations
        grouped = df.groupby('topic')['value']

        agg_dict = {}

        for agg in aggregations:
            agg_lower = agg.lower()

            if agg_lower == 'current':
                # Get the most recent value (last timestamp) for each topic
                # Sort by timestamp descending and take first value per group
                current_values = df.sort_values('timestamp', ascending=False).groupby('topic')['value'].first()
                agg_dict[f'{short_metric_name}_current'] = current_values
            elif agg_lower == 'max':
                agg_dict[f'{short_metric_name}_max'] = grouped.max()
            elif agg_lower == 'median':
                agg_dict[f'{short_metric_name}_median'] = grouped.median()
            elif agg_lower in ['mean', 'avg', 'average']:
                agg_dict[f'{short_metric_name}_average'] = grouped.mean()
            elif agg_lower == 'min':
                agg_dict[f'{short_metric_name}_min'] = grouped.min()
            elif agg_lower == 'sum':
                agg_dict[f'{short_metric_name}_sum'] = grouped.sum()
            elif agg_lower == 'count':
                agg_dict[f'{short_metric_name}_count'] = grouped.count()
            else:
                logger.warning(f"Unknown aggregation: {agg}")

        if not agg_dict:
            return pd.DataFrame()

        # Create DataFrame from aggregations
        result_df = pd.DataFrame(agg_dict)
        result_df.index.name = 'topic'
        result_df = result_df.reset_index()

        return result_df

    def merge_metrics(
        self,
        metric_dfs: Dict[str, pd.DataFrame]
    ) -> pd.DataFrame:
        """
        Merge multiple metric DataFrames into one.

        Args:
            metric_dfs: Dictionary mapping metric names to DataFrames

        Returns:
            Merged DataFrame with all metrics
        """
        if not metric_dfs:
            return pd.DataFrame()

        # Start with first DataFrame
        metric_names = list(metric_dfs.keys())
        result_df = metric_dfs[metric_names[0]].copy()

        # Merge remaining DataFrames
        for metric_name in metric_names[1:]:
            df = metric_dfs[metric_name]

            result_df = result_df.merge(
                df,
                on='topic',
                how='outer'
            )

        # Fill any NaN values with 0 (for topics that don't have all metrics)
        result_df = result_df.fillna(0)

        # Sort by retained_bytes_max (descending) then by topic name (ascending)
        sort_columns = []
        sort_ascending = []

        # Primary sort: retained_bytes_max (descending, if column exists)
        retained_bytes_col = 'retained_bytes_max'
        if retained_bytes_col in result_df.columns:
            sort_columns.append(retained_bytes_col)
            sort_ascending.append(False)  # Descending - largest first

        # Secondary sort: topic name (ascending)
        sort_columns.append('topic')
        sort_ascending.append(True)  # Ascending - alphabetical

        result_df = result_df.sort_values(
            by=sort_columns,
            ascending=sort_ascending
        ).reset_index(drop=True)

        # Reorder columns: topic first, then retained_bytes metrics, then others
        column_order = ['topic']

        # Add retained_bytes columns first
        retained_cols = sorted([col for col in result_df.columns
                               if 'retained_bytes' in col])
        column_order.extend(retained_cols)

        # Add all other columns (excluding topic and retained_bytes)
        other_cols = sorted([col for col in result_df.columns
                            if col != 'topic' and 'retained_bytes' not in col])
        column_order.extend(other_cols)

        # Reorder DataFrame
        result_df = result_df[column_order]

        return result_df

    def get_summary_statistics(self, df: pd.DataFrame) -> Dict[str, Any]:
        """
        Get summary statistics for the processed data.

        Args:
            df: Processed DataFrame

        Returns:
            Dictionary with summary statistics
        """
        if df.empty:
            return {
                'total_topics': 0,
                'total_columns': 0
            }

        summary = {
            'total_topics': len(df),
            'total_columns': len(df.columns),
            'topics': df['topic'].tolist() if 'topic' in df.columns else []
        }

        # Add per-metric summaries
        for col in df.columns:
            if col != 'topic':
                summary[f'{col}_total'] = df[col].sum()

        return summary

    def format_metric_name(self, metric_full_name: str) -> str:
        """
        Format metric name for use in column names.

        Extracts the short name from full metric path.

        Args:
            metric_full_name: Full metric name (e.g., io.confluent.kafka.server/received_bytes)

        Returns:
            Short metric name (e.g., received_bytes)
        """
        if '/' in metric_full_name:
            return metric_full_name.split('/')[-1]
        return metric_full_name

    def _parse_granularity_seconds(self, granularity: str) -> int:
        """
        Parse ISO 8601 duration format to get seconds.

        Args:
            granularity: ISO 8601 duration (e.g., PT1H, PT1M, PT30S)

        Returns:
            Number of seconds in the duration
        """
        import re

        # Parse ISO 8601 duration format (e.g., PT1H, PT30M, PT1H30M)
        # P = Period, T = Time separator
        # H = Hours, M = Minutes, S = Seconds
        pattern = r'PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?'
        match = re.match(pattern, granularity)

        if not match:
            logger.warning(f"Could not parse granularity '{granularity}', defaulting to 3600 seconds (1 hour)")
            return 3600

        hours = int(match.group(1) or 0)
        minutes = int(match.group(2) or 0)
        seconds = int(match.group(3) or 0)

        total_seconds = hours * 3600 + minutes * 60 + seconds

        if total_seconds == 0:
            logger.warning(f"Granularity '{granularity}' resulted in 0 seconds, defaulting to 3600")
            return 3600

        logger.debug(f"Parsed granularity '{granularity}' as {total_seconds} seconds")
        return total_seconds
