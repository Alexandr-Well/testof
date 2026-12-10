"""Emulation of an external payment gateway."""

import asyncio
import logging
import random
from collections.abc import Awaitable, Callable

from payments.domain.models import Payment, PaymentStatus

logger = logging.getLogger(__name__)


class EmulatedPaymentGateway:
    """Gateway that answers after a random delay with a configured success rate."""

    def __init__(
        self,
        random_generator: random.Random,
        min_delay_seconds: float,
        max_delay_seconds: float,
        success_rate: float,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._random_generator = random_generator
        self._min_delay_seconds = min_delay_seconds
        self._max_delay_seconds = max_delay_seconds
        self._success_rate = success_rate
        self._sleep = sleep

    async def charge(self, payment: Payment) -> PaymentStatus:
        """
        Emulates charging the payment.

        Args:
            payment (Payment): Payment to charge.

        Returns:
            PaymentStatus: SUCCEEDED with the configured probability, otherwise FAILED.
        """
        delay_seconds = self._random_generator.uniform(
            self._min_delay_seconds, self._max_delay_seconds
        )
        await self._sleep(delay_seconds)
        is_charged = self._random_generator.random() < self._success_rate

        gateway_status = PaymentStatus.SUCCEEDED if is_charged else PaymentStatus.FAILED
        logger.info(
            "Gateway answered",
            extra={"payment_id": str(payment.id), "status": gateway_status},
        )

        return gateway_status
