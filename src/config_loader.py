"""
Configuration loader and validator.
"""

import os
import re
from typing import Dict, Any
import yaml
from dotenv import load_dotenv

from .utils.logger import get_logger

logger = get_logger()


class ConfigurationError(Exception):
    """Exception raised for configuration errors."""
    pass


def substitute_env_vars(config: Any) -> Any:
    """
    Recursively substitute environment variables in configuration.

    Supports ${VAR_NAME} syntax.

    Args:
        config: Configuration value (dict, list, str, or other)

    Returns:
        Configuration with environment variables substituted
    """
    if isinstance(config, dict):
        return {key: substitute_env_vars(value) for key, value in config.items()}
    elif isinstance(config, list):
        return [substitute_env_vars(item) for item in config]
    elif isinstance(config, str):
        # Match ${VAR_NAME} pattern
        pattern = r'\$\{([^}]+)\}'
        matches = re.findall(pattern, config)

        for var_name in matches:
            env_value = os.getenv(var_name)
            if env_value is None:
                raise ConfigurationError(
                    f"Environment variable '{var_name}' not found. "
                    f"Please set it in your environment or .env file."
                )
            config = config.replace(f'${{{var_name}}}', env_value)

        return config
    else:
        return config


def validate_cluster_id(cluster_id: str):
    """
    Validate Kafka cluster ID format.

    Args:
        cluster_id: Cluster ID to validate

    Raises:
        ConfigurationError: If cluster ID is invalid
    """
    if not cluster_id:
        raise ConfigurationError("Cluster ID is required")

    # Cluster IDs typically follow the format: lkc-xxxxx
    if not re.match(r'^lkc-[a-z0-9]+$', cluster_id):
        logger.warning(
            f"Cluster ID '{cluster_id}' doesn't match expected format 'lkc-xxxxx'. "
            "Proceeding anyway, but verify this is correct."
        )


def validate_config(config: Dict[str, Any]):
    """
    Validate configuration structure and required fields.

    Args:
        config: Configuration dictionary

    Raises:
        ConfigurationError: If configuration is invalid
    """
    # Check required top-level sections
    required_sections = ['confluent_cloud', 'metrics', 'processing', 'export']
    for section in required_sections:
        if section not in config:
            raise ConfigurationError(f"Missing required section: '{section}'")

    # Validate Confluent Cloud section
    cc_config = config['confluent_cloud']
    required_cc_fields = ['api_endpoint', 'api_key', 'api_secret', 'cluster_id', 'dataset']
    for field in required_cc_fields:
        if field not in cc_config or not cc_config[field]:
            raise ConfigurationError(
                f"Missing required field in confluent_cloud section: '{field}'"
            )

    # Validate cluster ID format
    validate_cluster_id(cc_config['cluster_id'])

    # Validate metrics section
    metrics_config = config['metrics']
    if 'time_range' not in metrics_config:
        raise ConfigurationError("Missing 'time_range' in metrics section")

    if 'days' not in metrics_config['time_range']:
        raise ConfigurationError("Missing 'days' in metrics.time_range section")

    if 'metrics_list' not in metrics_config or not metrics_config['metrics_list']:
        raise ConfigurationError("Missing or empty 'metrics_list' in metrics section")

    # Validate processing section
    processing_config = config['processing']
    if 'aggregations' not in processing_config or not processing_config['aggregations']:
        raise ConfigurationError("Missing or empty 'aggregations' in processing section")

    if 'group_by' not in processing_config or not processing_config['group_by']:
        raise ConfigurationError("Missing or empty 'group_by' in processing section")

    # Validate export section
    export_config = config['export']
    if 'output_directory' not in export_config:
        raise ConfigurationError("Missing 'output_directory' in export section")

    logger.info("Configuration validation passed")


def load_config(config_path: str = "config/config.yaml") -> Dict[str, Any]:
    """
    Load and validate configuration from YAML file.

    Args:
        config_path: Path to configuration file

    Returns:
        Validated configuration dictionary

    Raises:
        ConfigurationError: If configuration is invalid
    """
    # Load environment variables from .env file if it exists
    load_dotenv()

    # Check if config file exists
    if not os.path.exists(config_path):
        raise ConfigurationError(
            f"Configuration file not found: {config_path}\n"
            "Please create it from config.example.yaml"
        )

    # Load YAML
    try:
        with open(config_path, 'r') as f:
            config = yaml.safe_load(f)
    except yaml.YAMLError as e:
        raise ConfigurationError(f"Failed to parse YAML configuration: {e}")

    # Substitute environment variables
    try:
        config = substitute_env_vars(config)
    except ConfigurationError as e:
        raise ConfigurationError(
            f"Configuration error: {e}\n"
            "Make sure to set required environment variables or create a .env file"
        )

    # Validate configuration
    validate_config(config)

    return config


def get_logging_config(config: Dict[str, Any]) -> Dict[str, Any]:
    """
    Extract logging configuration with defaults.

    Args:
        config: Full configuration dictionary

    Returns:
        Logging configuration
    """
    logging_config = config.get('logging', {})

    return {
        'level': logging_config.get('level', 'INFO'),
        'log_file': logging_config.get('file'),
        'console': logging_config.get('console', True)
    }
