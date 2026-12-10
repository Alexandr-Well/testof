import random

import pytest

from payments.adapters.gateway.emulator import EmulatedPaymentGateway
from payments.domain.models import PaymentStatus
from tests.factories import build_payment


class FixedRandom(random.Random):
    def __init__(self, value: float) -> None:
        super().__init__()
        self.value = value

    def random(self) -> float:
        return self.value


class SleepRecorder:
    def __init__(self) -> None:
        self.delays: list[float] = []

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)


def build_gateway(random_generator: random.Random, sleep: SleepRecorder) -> EmulatedPaymentGateway:
    return EmulatedPaymentGateway(
        random_generator=random_generator,
        min_delay_seconds=2.0,
        max_delay_seconds=5.0,
        success_rate=0.9,
        sleep=sleep,
    )


@pytest.mark.parametrize(
    "random_value,expected_status",
    [(0.0, PaymentStatus.SUCCEEDED), (0.899, PaymentStatus.SUCCEEDED), (0.9, PaymentStatus.FAILED)],
)
async def test_gateway_result_by_random_value(
    random_value: float, expected_status: PaymentStatus
) -> None:
    gateway = build_gateway(random_generator=FixedRandom(value=random_value), sleep=SleepRecorder())

    assert await gateway.charge(payment=build_payment()) is expected_status


async def test_gateway_delay_is_between_two_and_five_seconds() -> None:
    sleep = SleepRecorder()
    gateway = build_gateway(random_generator=random.Random(42), sleep=sleep)

    for _ in range(200):
        await gateway.charge(payment=build_payment())

    assert all(2.0 <= delay <= 5.0 for delay in sleep.delays)
