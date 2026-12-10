from collections.abc import Callable
from datetime import timedelta

from payments.adapters.unit_of_work import SqlAlchemyUnitOfWork
from payments.domain.models import OutboxEvent, OutboxStatus, Payment, PaymentStatus
from tests.factories import build_outbox_event, build_payment

UnitOfWorkFactory = Callable[[], SqlAlchemyUnitOfWork]


async def store(
    unit_of_work_factory: UnitOfWorkFactory, payment: Payment, events: list[OutboxEvent]
) -> None:
    async with unit_of_work_factory() as unit_of_work:
        await unit_of_work.payments.add_if_absent(payment=payment)
        for event in events:
            await unit_of_work.outbox.add(event=event)
        await unit_of_work.commit()


async def test_add_if_absent_returns_false_for_same_key(
    unit_of_work_factory: UnitOfWorkFactory,
) -> None:
    await store(
        unit_of_work_factory=unit_of_work_factory,
        payment=build_payment(idempotency_key="key-1"),
        events=[],
    )

    async with unit_of_work_factory() as unit_of_work:
        was_added = await unit_of_work.payments.add_if_absent(
            payment=build_payment(idempotency_key="key-1")
        )

    assert not was_added


async def test_lock_ready_skips_event_with_future_next_attempt(
    unit_of_work_factory: UnitOfWorkFactory,
) -> None:
    payment = build_payment()
    ready_event = build_outbox_event(payment_id=payment.id)
    future_event = build_outbox_event(payment_id=payment.id, next_attempt_in=timedelta(hours=1))
    await store(
        unit_of_work_factory=unit_of_work_factory,
        payment=payment,
        events=[ready_event, future_event],
    )

    async with unit_of_work_factory() as unit_of_work:
        locked_events = await unit_of_work.outbox.lock_ready(limit=10)

    assert [event.id for event in locked_events] == [ready_event.id]


async def test_lock_ready_skips_rows_locked_by_another_session(
    unit_of_work_factory: UnitOfWorkFactory,
) -> None:
    payment = build_payment()
    first_event = build_outbox_event(payment_id=payment.id, next_attempt_in=timedelta(seconds=-2))
    second_event = build_outbox_event(payment_id=payment.id)
    await store(
        unit_of_work_factory=unit_of_work_factory,
        payment=payment,
        events=[first_event, second_event],
    )

    async with unit_of_work_factory() as first_unit_of_work:
        await first_unit_of_work.outbox.lock_ready(limit=1)
        async with unit_of_work_factory() as second_unit_of_work:
            locked_by_second = await second_unit_of_work.outbox.lock_ready(limit=10)

    assert [event.id for event in locked_by_second] == [second_event.id]


async def test_register_failure_counts_same_attempt_once(
    unit_of_work_factory: UnitOfWorkFactory,
) -> None:
    payment = build_payment()
    event = build_outbox_event(payment_id=payment.id, status=OutboxStatus.PUBLISHED)
    await store(unit_of_work_factory=unit_of_work_factory, payment=payment, events=[event])
    async with unit_of_work_factory() as unit_of_work:
        await unit_of_work.outbox.register_failure(
            event_id=event.id, attempt=1, retry_delay=timedelta(seconds=2)
        )
        await unit_of_work.commit()

    async with unit_of_work_factory() as unit_of_work:
        was_registered_again = await unit_of_work.outbox.register_failure(
            event_id=event.id, attempt=1, retry_delay=timedelta(seconds=2)
        )

    assert not was_registered_again


async def test_register_failure_without_delay_marks_event_dead(
    unit_of_work_factory: UnitOfWorkFactory,
) -> None:
    payment = build_payment()
    event = build_outbox_event(
        payment_id=payment.id, status=OutboxStatus.PUBLISHED, processing_attempts=2
    )
    await store(unit_of_work_factory=unit_of_work_factory, payment=payment, events=[event])

    async with unit_of_work_factory() as unit_of_work:
        await unit_of_work.outbox.register_failure(event_id=event.id, attempt=3, retry_delay=None)
        await unit_of_work.commit()
    async with unit_of_work_factory() as unit_of_work:
        stored_event = await unit_of_work.outbox.get(event_id=event.id)

    assert stored_event.status is OutboxStatus.DEAD


async def test_complete_if_pending_keeps_first_final_status(
    unit_of_work_factory: UnitOfWorkFactory,
) -> None:
    payment = build_payment()
    await store(unit_of_work_factory=unit_of_work_factory, payment=payment, events=[])

    async with unit_of_work_factory() as unit_of_work:
        await unit_of_work.payments.complete_if_pending(
            payment_id=payment.id, status=PaymentStatus.SUCCEEDED
        )
        await unit_of_work.payments.complete_if_pending(
            payment_id=payment.id, status=PaymentStatus.FAILED
        )
        await unit_of_work.commit()
    async with unit_of_work_factory() as unit_of_work:
        stored_payment = await unit_of_work.payments.get(payment_id=payment.id)

    assert stored_payment.status is PaymentStatus.SUCCEEDED
