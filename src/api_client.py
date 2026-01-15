"""
Confluent Cloud Metrics API client with authentication and error handling.
"""

from typing import Dict, Any, Optional
import requests

from .utils.logger import get_logger
from .utils.retry_handler import (
    RetryableError,
    NonRetryableError,
    is_retryable_status,
    extract_rate_limit_info,
    handle_rate_limit
)

logger = get_logger()


class APIClientError(Exception):
    """Base exception for API client errors."""
    pass


class AuthenticationError(APIClientError):
    """Exception for authentication errors (401)."""
    pass


class AuthorizationError(APIClientError):
    """Exception for authorization errors (403)."""
    pass


class RateLimitError(APIClientError):
    """Exception for rate limit errors (429)."""
    pass


class ConfluentCloudAPIClient:
    """
    Client for Confluent Cloud Metrics API.

    Handles authentication, request execution, and error handling.
    """

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        endpoint: str = "https://api.telemetry.confluent.cloud",
        timeout: int = 30,
        verify_ssl: bool = True
    ):
        """
        Initialize API client.

        Args:
            api_key: Confluent Cloud API key
            api_secret: Confluent Cloud API secret
            endpoint: API endpoint URL
            timeout: Request timeout in seconds
            verify_ssl: Whether to verify SSL certificates
        """
        self.endpoint = endpoint.rstrip('/')
        self.timeout = timeout
        self.verify_ssl = verify_ssl

        # Create session with basic auth
        self.session = requests.Session()
        self.session.auth = (api_key, api_secret)
        self.session.headers.update({
            'Content-Type': 'application/json',
            'Accept': 'application/json'
        })

        logger.info(f"Initialized API client for endpoint: {self.endpoint}")

    def query_metrics(
        self,
        dataset: str,
        query_payload: Dict[str, Any],
        page_token: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Execute metrics query.

        Args:
            dataset: Dataset name (e.g., 'cloud')
            query_payload: Query payload as dictionary
            page_token: Optional pagination token

        Returns:
            API response as dictionary

        Raises:
            AuthenticationError: If authentication fails (401)
            AuthorizationError: If authorization fails (403)
            RateLimitError: If rate limit is exceeded (429)
            RetryableError: For retryable errors (5xx)
            NonRetryableError: For non-retryable errors
        """
        url = f"{self.endpoint}/v2/metrics/{dataset}/query"

        # Add page token if provided
        params = {}
        if page_token:
            params['page_token'] = page_token

        logger.debug(f"Querying metrics: {url}")
        logger.debug(f"Payload: {query_payload}")

        try:
            response = self.session.post(
                url,
                json=query_payload,
                params=params if params else None,
                timeout=self.timeout,
                verify=self.verify_ssl
            )

            return self._handle_response(response)

        except requests.exceptions.Timeout:
            logger.error(f"Request timeout after {self.timeout} seconds")
            raise NonRetryableError(f"Request timeout after {self.timeout} seconds")

        except requests.exceptions.ConnectionError as e:
            logger.error(f"Connection error: {e}")
            raise RetryableError(f"Connection error: {e}")

        except requests.exceptions.RequestException as e:
            logger.error(f"Request error: {e}")
            raise NonRetryableError(f"Request error: {e}")

    def get_metric_descriptors(
        self,
        dataset: str,
        resource_type: Optional[str] = None,
        page_token: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Get metric descriptors for a dataset.

        Args:
            dataset: Dataset name (e.g., 'cloud')
            resource_type: Optional resource type filter
            page_token: Optional pagination token

        Returns:
            API response as dictionary

        Raises:
            Similar exceptions as query_metrics
        """
        url = f"{self.endpoint}/v2/metrics/{dataset}/descriptors/metrics"

        params = {}
        if resource_type:
            params['resource_type'] = resource_type
        if page_token:
            params['page_token'] = page_token

        logger.debug(f"Getting metric descriptors: {url}")

        try:
            response = self.session.get(
                url,
                params=params if params else None,
                timeout=self.timeout,
                verify=self.verify_ssl
            )

            return self._handle_response(response)

        except requests.exceptions.Timeout:
            logger.error(f"Request timeout after {self.timeout} seconds")
            raise NonRetryableError(f"Request timeout after {self.timeout} seconds")

        except requests.exceptions.ConnectionError as e:
            logger.error(f"Connection error: {e}")
            raise RetryableError(f"Connection error: {e}")

        except requests.exceptions.RequestException as e:
            logger.error(f"Request error: {e}")
            raise NonRetryableError(f"Request error: {e}")

    def _handle_response(self, response: requests.Response) -> Dict[str, Any]:
        """
        Handle API response and raise appropriate exceptions.

        Args:
            response: HTTP response object

        Returns:
            Response JSON as dictionary

        Raises:
            AuthenticationError: For 401 errors
            AuthorizationError: For 403 errors
            RateLimitError: For 429 errors
            RetryableError: For 5xx errors
            NonRetryableError: For other errors
        """
        # Log rate limit info if available
        rate_limit_info = extract_rate_limit_info(response)
        if rate_limit_info.get('remaining'):
            logger.debug(
                f"Rate limit: {rate_limit_info['remaining']}/{rate_limit_info['limit']} "
                f"remaining, resets in {rate_limit_info['reset']}s"
            )

        # Handle successful responses
        if response.status_code == 200:
            return response.json()

        # Handle authentication errors
        if response.status_code == 401:
            error_msg = (
                "Authentication failed. Check CONFLUENT_API_KEY and CONFLUENT_API_SECRET. "
                "Ensure you're using a Cloud API Key, not a Cluster API Key."
            )
            logger.error(error_msg)
            raise AuthenticationError(error_msg)

        # Handle authorization errors
        if response.status_code == 403:
            try:
                error_details = response.json()
                error_msg = error_details.get('message', 'Access denied')
            except:
                error_msg = "Access denied"

            full_msg = (
                f"Authorization failed: {error_msg}. "
                "Verify that your API key has access to the specified cluster."
            )
            logger.error(full_msg)
            raise AuthorizationError(full_msg)

        # Handle rate limit errors
        if response.status_code == 429:
            handle_rate_limit(response)
            error_msg = "Rate limit exceeded"
            logger.warning(error_msg)
            raise RateLimitError(error_msg)

        # Handle retryable errors (5xx)
        if is_retryable_status(response.status_code):
            error_msg = f"Server error: {response.status_code}"
            logger.warning(error_msg)
            raise RetryableError(error_msg)

        # Handle other errors
        try:
            error_details = response.json()
            error_msg = error_details.get('message', f'HTTP {response.status_code}')
        except:
            error_msg = f'HTTP {response.status_code}'

        logger.error(f"API error: {error_msg}")
        logger.error(f"Response: {response.text[:500]}")
        raise NonRetryableError(f"API error: {error_msg}")

    def close(self):
        """Close the session."""
        self.session.close()
        logger.debug("API client session closed")
