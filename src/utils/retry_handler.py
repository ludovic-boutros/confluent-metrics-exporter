"""
Retry logic with exponential backoff for API requests.
"""

import time
from typing import Callable, Any
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log
)
import logging
import requests

from .logger import get_logger

logger = get_logger()


class RetryableError(Exception):
    """Exception for retryable errors."""
    pass


class NonRetryableError(Exception):
    """Exception for non-retryable errors."""
    pass


def is_retryable_status(status_code: int) -> bool:
    """
    Determine if an HTTP status code is retryable.

    Args:
        status_code: HTTP status code

    Returns:
        True if retryable, False otherwise
    """
    # Retry on rate limit and server errors
    return status_code == 429 or 500 <= status_code < 600


def create_retry_decorator(
    max_attempts: int = 5,
    initial_backoff: float = 1.0,
    max_backoff: float = 60.0,
    exponential_base: int = 2
):
    """
    Create a retry decorator with exponential backoff.

    Args:
        max_attempts: Maximum number of retry attempts
        initial_backoff: Initial backoff time in seconds
        max_backoff: Maximum backoff time in seconds
        exponential_base: Base for exponential backoff

    Returns:
        Configured retry decorator
    """
    return retry(
        stop=stop_after_attempt(max_attempts),
        wait=wait_exponential(
            multiplier=initial_backoff,
            max=max_backoff,
            exp_base=exponential_base
        ),
        retry=retry_if_exception_type(RetryableError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True
    )


def handle_rate_limit(response: requests.Response, wait_time: int = None):
    """
    Handle rate limit response by sleeping for the specified duration.

    Args:
        response: HTTP response object
        wait_time: Optional wait time in seconds (overrides header)
    """
    if wait_time is None:
        # Try to get wait time from rateLimit-reset header
        rate_limit_reset = response.headers.get('rateLimit-reset')
        if rate_limit_reset:
            try:
                wait_time = int(rate_limit_reset)
            except (ValueError, TypeError):
                wait_time = 60  # Default to 60 seconds
        else:
            wait_time = 60

    logger.warning(
        f"Rate limit exceeded. Waiting {wait_time} seconds before retry..."
    )
    time.sleep(wait_time)


def extract_rate_limit_info(response: requests.Response) -> dict:
    """
    Extract rate limit information from response headers.

    Args:
        response: HTTP response object

    Returns:
        Dictionary with rate limit info
    """
    return {
        'limit': response.headers.get('rateLimit-limit'),
        'remaining': response.headers.get('rateLimit-remaining'),
        'reset': response.headers.get('rateLimit-reset')
    }


class RateLimiter:
    """Simple rate limiter to stay within API limits."""

    def __init__(self, max_requests_per_minute: int = 250):
        """
        Initialize rate limiter.

        Args:
            max_requests_per_minute: Maximum requests allowed per minute
        """
        self.max_requests_per_minute = max_requests_per_minute
        self.requests = []
        self.logger = get_logger()

    def wait_if_needed(self):
        """Wait if rate limit would be exceeded."""
        now = time.time()

        # Remove requests older than 60 seconds
        self.requests = [req_time for req_time in self.requests if now - req_time < 60]

        # Check if we're at the limit
        if len(self.requests) >= self.max_requests_per_minute:
            # Calculate how long to wait
            oldest_request = min(self.requests)
            wait_time = 60 - (now - oldest_request) + 1  # Add 1 second buffer

            if wait_time > 0:
                self.logger.info(
                    f"Rate limit approaching. Waiting {wait_time:.1f} seconds..."
                )
                time.sleep(wait_time)

                # Clear old requests after waiting
                now = time.time()
                self.requests = [req_time for req_time in self.requests if now - req_time < 60]

        # Record this request
        self.requests.append(time.time())

    def reset(self):
        """Reset the rate limiter."""
        self.requests = []
