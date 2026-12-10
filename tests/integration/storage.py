from payments.domain.models import OutboxEvent, Payment
from payments.domain.ports import UnitOfWorkFactory


async def store(
    unit_of_work_factory: UnitOfWorkFactory, payment: Payment, events: list[OutboxEvent]
) -> None:
    async with unit_of_work_factory() as unit_of_work:
        await unit_of_work.payments.add_if_absent(payment=payment)
        for event in events:
            await unit_of_work.outbox.add(event=event)
        await unit_of_work.commit()
