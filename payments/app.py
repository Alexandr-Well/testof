"""FastAPI application of the payments API."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from payments.api.router import router
from payments.database import create_engine, create_session_factory
from payments.domain.errors import IdempotencyConflictError, PaymentNotFoundError
from payments.settings import get_database_settings


@asynccontextmanager
async def lifespan(application: FastAPI) -> AsyncIterator[None]:
    """
    Opens the database pool for the application lifetime.

    Args:
        application (FastAPI): The application.
    """
    engine = create_engine(database_url=get_database_settings().database_url)
    application.state.session_factory = create_session_factory(engine=engine)

    yield

    await engine.dispose()


async def handle_payment_not_found(_: Request, error: PaymentNotFoundError) -> JSONResponse:
    """Maps a missing payment to 404."""
    return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content={"detail": str(error)})


async def handle_idempotency_conflict(_: Request, error: IdempotencyConflictError) -> JSONResponse:
    """Maps a reused idempotency key with a different body to 409."""
    return JSONResponse(status_code=status.HTTP_409_CONFLICT, content={"detail": str(error)})


def create_app() -> FastAPI:
    """
    Creates the payments API application.

    Returns:
        FastAPI: Configured application.
    """
    logging.basicConfig(level=logging.INFO)
    application = FastAPI(title="Payments API", lifespan=lifespan)
    application.include_router(router)
    application.add_exception_handler(PaymentNotFoundError, handle_payment_not_found)
    application.add_exception_handler(IdempotencyConflictError, handle_idempotency_conflict)

    return application


app = create_app()
