from collections.abc import Callable
from datetime import timedelta

import pytest

from payments.domain.retry import get_processing_retry_delay, get_publish_retry_delay


@pytest.mark.parametrize("failed_attempts,seconds", [(1, 2), (2, 4)])
def test_processing_delay_is_power_of_two(failed_attempts: int, seconds: int) -> None:
    assert get_processing_retry_delay(failed_attempts=failed_attempts) == timedelta(seconds=seconds)


@pytest.mark.parametrize("failed_attempts,seconds", [(1, 2), (5, 32), (6, 60), (100_000, 60)])
def test_publish_delay_is_capped(failed_attempts: int, seconds: int) -> None:
    assert get_publish_retry_delay(failed_attempts=failed_attempts) == timedelta(seconds=seconds)


@pytest.mark.parametrize("delay_function", [get_processing_retry_delay, get_publish_retry_delay])
@pytest.mark.parametrize("failed_attempts", [0, -1])
def test_delay_rejects_non_positive_attempts(
    delay_function: Callable[..., timedelta], failed_attempts: int
) -> None:
    with pytest.raises(ValueError):
        delay_function(failed_attempts=failed_attempts)
