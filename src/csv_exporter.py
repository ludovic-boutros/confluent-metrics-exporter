"""
CSV exporter for metrics data.
"""

import os
from datetime import datetime
from typing import Dict, Any
import pandas as pd

from .utils.logger import get_logger

logger = get_logger()


class CSVExporter:
    """
    Export processed metrics to CSV files.
    """

    def __init__(self, output_config: Dict[str, Any]):
        """
        Initialize CSV exporter.

        Args:
            output_config: Export configuration
        """
        self.output_directory = output_config.get('output_directory', './output')
        self.filename_template = output_config.get(
            'filename_template',
            'kafka_metrics_{cluster_id}_{timestamp}.csv'
        )
        self.include_timestamp = output_config.get('include_timestamp', True)
        self.timestamp_format = output_config.get('timestamp_format', '%Y%m%d_%H%M%S')

    def export(
        self,
        df: pd.DataFrame,
        cluster_id: str,
        metadata: Dict[str, Any]
    ) -> str:
        """
        Export DataFrame to CSV file.

        Args:
            df: DataFrame to export
            cluster_id: Cluster ID for filename
            metadata: Metadata to include in file header

        Returns:
            Path to exported CSV file

        Raises:
            Exception: If export fails
        """
        if df.empty:
            logger.warning("DataFrame is empty, nothing to export")
            return None

        # Ensure output directory exists
        self._ensure_output_directory()

        # Generate filename
        filename = self._generate_filename(cluster_id)
        filepath = os.path.join(self.output_directory, filename)

        logger.info(f"Exporting data to: {filepath}")

        try:
            # Write metadata as comments at the top
            with open(filepath, 'w') as f:
                self._write_metadata_header(f, metadata)

            # Append DataFrame to file
            df.to_csv(filepath, mode='a', index=False)

            logger.info(f"Successfully exported {len(df)} rows to {filepath}")

            return filepath

        except Exception as e:
            logger.error(f"Failed to export CSV: {e}")
            raise

    def _ensure_output_directory(self):
        """Create output directory if it doesn't exist."""
        if not os.path.exists(self.output_directory):
            os.makedirs(self.output_directory)
            logger.info(f"Created output directory: {self.output_directory}")

    def _generate_filename(self, cluster_id: str) -> str:
        """
        Generate filename from template.

        Args:
            cluster_id: Cluster ID

        Returns:
            Generated filename
        """
        filename = self.filename_template

        # Replace cluster_id placeholder
        filename = filename.replace('{cluster_id}', cluster_id)

        # Replace timestamp placeholder
        if self.include_timestamp and '{timestamp}' in filename:
            timestamp = datetime.now().strftime(self.timestamp_format)
            filename = filename.replace('{timestamp}', timestamp)

        return filename

    def _write_metadata_header(self, file_handle, metadata: Dict[str, Any]):
        """
        Write metadata as comments at the beginning of CSV file.

        Args:
            file_handle: Open file handle
            metadata: Metadata dictionary
        """
        file_handle.write(f"# Confluent Cloud Metrics Export\n")
        file_handle.write(f"# Generated: {metadata.get('generated_at', 'N/A')}\n")
        file_handle.write(f"# Cluster ID: {metadata.get('cluster_id', 'N/A')}\n")
        file_handle.write(f"# Time Range: {metadata.get('time_range', 'N/A')}\n")
        file_handle.write(f"# Granularity: {metadata.get('granularity', 'N/A')}\n")
        file_handle.write(f"# Aggregations: {metadata.get('aggregations', 'N/A')}\n")
        file_handle.write(f"# Total Topics: {metadata.get('total_topics', 'N/A')}\n")
        file_handle.write(f"# Note: sent/received bytes and records are normalized to rates (per second)\n")

        # Add any custom metadata
        for key, value in metadata.items():
            if key not in ['generated_at', 'cluster_id', 'time_range', 'granularity', 'aggregations', 'total_topics']:
                file_handle.write(f"# {key}: {value}\n")

        file_handle.write("#\n")

    def get_output_path(self, cluster_id: str) -> str:
        """
        Get the full output path without actually creating the file.

        Args:
            cluster_id: Cluster ID

        Returns:
            Full path where file would be exported
        """
        filename = self._generate_filename(cluster_id)
        return os.path.join(self.output_directory, filename)
