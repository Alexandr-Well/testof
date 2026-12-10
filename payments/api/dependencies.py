"""FastAPI dependencies of the payments API."""

import secrets
from typing import Annotated

from fastapi import Depends, Header, HTTPException, Request, status

from payments.adapters.unit_of_work import SqlAlchemyUnitOfWork
from payments.domain.payments import PaymentService
from payments.settings import ApiSettings, get_api_settings


async def verify_api_key(
    settings: Annotated[ApiSettings, Depends(get_api_settings)],
    api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> None:
    """
    Rejects requests without the static API key.

    Args:
        settings (ApiSettings): API settings with the expected key.
        api_key (str | None): Value of the X-API-Key header.

    Raises:
        HTTPException: 401 if the key is missing or wrong.
    """
    expected_key = settings.api_key.get_secret_value().encode()
    is_key_valid = bool(api_key) and secrets.compare_digest(api_key.encode(), expected_key)

    if not is_key_valid:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key",
            headers={"WWW-Authenticate": "ApiKey"},
        )


def get_payment_service(request: Request) -> PaymentService:
    """
    Builds the payment service on the application session factory.

    Args:
        request (Request): Current request.

    Returns:
        PaymentService: Service creating a unit of work per operation.
    """
    session_factory = request.app.state.session_factory

    return PaymentService(
        unit_of_work_factory=lambda: SqlAlchemyUnitOfWork(session_factory=session_factory)
    )
