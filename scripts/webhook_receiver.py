"""Demo webhook receiver: /ok confirms notifications, /fail always answers 500."""

import logging
from typing import Any

import uvicorn
from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

RECEIVER_HOST = "0.0.0.0"
RECEIVER_PORT = 8080

logger = logging.getLogger("webhook_receiver")
app = FastAPI(title="Demo webhook receiver")
received_notifications: list[dict[str, Any]] = []


async def record_notification(request: Request, endpoint: str) -> dict[str, Any]:
    """
    Stores and logs an incoming notification.

    Args:
        request (Request): Incoming webhook request.
        endpoint (str): Name of the receiving endpoint.

    Returns:
        dict[str, Any]: Notification body.
    """
    notification = await request.json()
    received_notifications.append({"endpoint": endpoint, "body": notification})
    logger.info("Webhook received on /%s: %s", endpoint, notification)

    return notification


@app.post("/ok")
async def receive_ok(request: Request) -> dict[str, str]:
    """Confirms the notification."""
    await record_notification(request=request, endpoint="ok")

    return {"result": "accepted"}


@app.post("/fail")
async def receive_fail(request: Request) -> JSONResponse:
    """Records the notification and answers 500 to trigger retries."""
    await record_notification(request=request, endpoint="fail")

    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, content={"result": "failed"}
    )


@app.get("/received")
async def list_received() -> list[dict[str, Any]]:
    """Returns all notifications received since start."""
    return received_notifications


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    uvicorn.run(app, host=RECEIVER_HOST, port=RECEIVER_PORT)
