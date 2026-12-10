"""Processing of a payment: gateway charge, final status and webhook notification."""

import logging
from enum import StrEnum

from payments.domain.models import OutboxEvent, OutboxStatus, Payment, PaymentCreated, PaymentStatus
from payments.domain.ports import PaymentGateway, UnitOfWorkFactory, WebhookSender
from payments.domain.retry import MAX_PROCESSING_ATTEMPTS, get_processing_retry_delay

logger = logging.getLogger(__name__)


class ProcessingOutcome(StrEnum):
    """What to do with the broker message after processing."""

    ACK = "ack"
    REJECT = "reject"


class PaymentProcessor:
    """Processes payment messages idempotently with retries planned in the outbox."""

    def __init__(
        self,
        unit_of_work_factory: UnitOfWorkFactory,
        gateway: PaymentGateway,
        webhook_sender: WebhookSender,
    ) -> None:
        self._unit_of_work_factory = unit_of_work_factory
        self._gateway = gateway
        self._webhook_sender = webhook_sender

    async def process(self, message: PaymentCreated) -> ProcessingOutcome:
        """
        Processes one attempt of a payment event.

        Processed events and messages of an outdated attempt, including late duplicates of
        dead events, are acknowledged without side effects. Unknown and dead events are
        rejected to the dead letter queue. A failed attempt is counted in the outbox: the
        first two are retried by the relay, the third one is rejected.

        Args:
            message (PaymentCreated): Message of the processing attempt.

        Returns:
            ProcessingOutcome: ACK to drop the message, REJECT to dead-letter it.

        Raises:
            Exception: If the failed attempt could not be stored, so the message must be
                redelivered.
        """
        async with self._unit_of_work_factory() as unit_of_work:
            event = await unit_of_work.outbox.get(event_id=message.event_id)

        if not event:
            logger.warning("Unknown event", extra={"event_id": str(message.event_id)})
            return ProcessingOutcome.REJECT

        if not is_current_attempt(event=event, attempt=message.attempt):
            logger.info("Outdated message skipped", extra={"event_id": str(event.id)})
            return ProcessingOutcome.ACK

        if event.status is OutboxStatus.DEAD:
            logger.warning("Dead event", extra={"event_id": str(event.id)})
            return ProcessingOutcome.REJECT

        try:
            await self._complete_payment(message=message)
        except Exception:  # pylint: disable=broad-exception-caught
            logger.exception(
                "Payment processing attempt failed",
                extra={"event_id": str(event.id), "attempt": message.attempt},
            )
            return await self._register_failure(message=message)

        return ProcessingOutcome.ACK

    async def _complete_payment(self, message: PaymentCreated) -> None:
        """Charges a pending payment, stores the result and delivers the webhook once."""
        async with self._unit_of_work_factory() as unit_of_work:
            payment = await unit_of_work.payments.get(payment_id=message.payment_id)

        if payment.status is PaymentStatus.PENDING:
            payment = await self._charge(payment=payment)

        if not payment.webhook_delivered_at:
            await self._webhook_sender.send(payment=payment)

        async with self._unit_of_work_factory() as unit_of_work:
            await unit_of_work.payments.mark_webhook_delivered(payment_id=payment.id)
            await unit_of_work.outbox.mark_processed(event_id=message.event_id)
            await unit_of_work.commit()

        logger.info(
            "Payment processed", extra={"payment_id": str(payment.id), "status": payment.status}
        )

    async def _charge(self, payment: Payment) -> Payment:
        """Charges the payment through the gateway and returns it with the stored status."""
        gateway_status = await self._gateway.charge(payment=payment)

        async with self._unit_of_work_factory() as unit_of_work:
            await unit_of_work.payments.complete_if_pending(
                payment_id=payment.id, status=gateway_status
            )
            await unit_of_work.commit()
            completed_payment = await unit_of_work.payments.get(payment_id=payment.id)

        return completed_payment

    async def _register_failure(self, message: PaymentCreated) -> ProcessingOutcome:
        """Counts the failed attempt and decides between a retry and the dead letter queue."""
        is_last_attempt = message.attempt >= MAX_PROCESSING_ATTEMPTS
        retry_delay = (
            None if is_last_attempt else get_processing_retry_delay(failed_attempts=message.attempt)
        )

        async with self._unit_of_work_factory() as unit_of_work:
            was_registered = await unit_of_work.outbox.register_failure(
                event_id=message.event_id, attempt=message.attempt, retry_delay=retry_delay
            )
            await unit_of_work.commit()

        if was_registered and is_last_attempt:
            return ProcessingOutcome.REJECT

        return ProcessingOutcome.ACK


def is_current_attempt(event: OutboxEvent, attempt: int) -> bool:
    """
    Checks that the message belongs to the attempt the outbox is waiting for.

    Args:
        event (OutboxEvent): Stored event.
        attempt (int): Attempt number from the message.

    Returns:
        bool: False for processed events and for duplicates of earlier attempts.
    """
    if event.status is OutboxStatus.PROCESSED:
        return False

    return attempt == event.processing_attempts + 1
