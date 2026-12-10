"""Retry delay formulas for event processing and publication."""

from datetime import timedelta

MAX_PROCESSING_ATTEMPTS = 3
RETRY_DELAY_BASE_SECONDS = 2
MAX_PUBLISH_RETRY_DELAY_SECONDS = 60
MAX_PUBLISH_RETRY_EXPONENT = 6


def get_processing_retry_delay(failed_attempts: int) -> timedelta:
    """
    Returns the delay before the next processing attempt.

    Args:
        failed_attempts (int): Number of failed processing attempts, starting from 1.

    Returns:
        timedelta: Delay of 2 ** failed_attempts seconds.

    Raises:
        ValueError: If failed_attempts is less than 1.
    """
    _validate_failed_attempts(failed_attempts=failed_attempts)

    return timedelta(seconds=RETRY_DELAY_BASE_SECONDS**failed_attempts)


def get_publish_retry_delay(failed_attempts: int) -> timedelta:
    """
    Returns the delay before the next publication attempt, capped for unlimited retries.

    Args:
        failed_attempts (int): Number of failed publication attempts, starting from 1.

    Returns:
        timedelta: Delay of min(2 ** failed_attempts, 60) seconds.

    Raises:
        ValueError: If failed_attempts is less than 1.
    """
    _validate_failed_attempts(failed_attempts=failed_attempts)
    exponent = min(failed_attempts, MAX_PUBLISH_RETRY_EXPONENT)
    delay_seconds = min(RETRY_DELAY_BASE_SECONDS**exponent, MAX_PUBLISH_RETRY_DELAY_SECONDS)

    return timedelta(seconds=delay_seconds)


def _validate_failed_attempts(failed_attempts: int) -> None:
    if failed_attempts < 1:
        raise ValueError(f"failed_attempts must be at least 1, got {failed_attempts}")
