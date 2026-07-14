"""
Brevo webhook receiver.
Goal: when someone clicks a link in a Brevo email, Brevo POSTs the click
event to this API, and we store it in PostgreSQL immediately.
"""
import os
import logging
from datetime import datetime, timezone

from fastapi import FastAPI, Request, HTTPException, Query
from dotenv import load_dotenv

from database import init_db, insert_click

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("brevo_webhook")

WEBHOOK_TOKEN = os.getenv("WEBHOOK_TOKEN")

app = FastAPI(title="Campaign Intel - Realtime API")


@app.on_event("startup")
def on_startup():
    init_db()
    logger.info("brevo_clicks table ready")


@app.get("/health")
async def health():
    return {"status": "ok"}


def _parse_timestamp(value):
    """Brevo sends event timestamps in different field names/formats
    depending on event type and API version. Parse defensively."""
    if not value:
        return None
    try:
        # Brevo commonly sends ISO 8601, e.g. '2026-07-14T10:00:00Z'
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None


@app.post("/brevo-webhook")
async def brevo_webhook(request: Request, token: str = Query(default=None)):
    # Brevo does not sign webhook payloads by default, so a shared-secret
    # query param is the simplest way to stop random internet traffic from
    # writing fake rows. Skipped if WEBHOOK_TOKEN isn't set (local testing).
    if WEBHOOK_TOKEN and token != WEBHOOK_TOKEN:
        raise HTTPException(status_code=401, detail="invalid or missing token")

    payload = await request.json()
    event_type = payload.get("event")

    # We only care about link clicks for this endpoint. Brevo sends many
    # other event types (delivered, opened, bounced...) to the same URL
    # if you subscribe to more than 'click' in the Brevo dashboard.
    if event_type != "click":
        logger.info("Ignoring non-click event: %s", event_type)
        return {"status": "ignored", "event": event_type}

    # Brevo's field names have varied across API versions/docs, so pull
    # from multiple plausible keys rather than assuming one fixed schema.
    contact_email = payload.get("email") or payload.get("contact_email")
    message_id = payload.get("message-id") or payload.get("id") or payload.get("messageId")
    campaign_id = payload.get("camp_id") or payload.get("campaign_id") or payload.get("id")
    clicked_url = payload.get("url") or payload.get("link")
    event_ts = _parse_timestamp(payload.get("ts_event") or payload.get("date") or payload.get("timestamp"))

    if not contact_email:
        logger.warning("Click event received with no contact identifier: %s", payload)
        return {"status": "warning", "detail": "no contact_email in payload", "event": event_type}

    try:
        click_id = insert_click(
            event_type=event_type,
            message_id=str(message_id) if message_id is not None else None,
            contact_email=contact_email,
            campaign_id=str(campaign_id) if campaign_id is not None else None,
            clicked_url=clicked_url,
            event_timestamp=event_ts or datetime.now(timezone.utc),
            raw_payload=payload,
        )
    except Exception:
        logger.exception("Failed to insert Brevo click into PostgreSQL")
        raise HTTPException(status_code=500, detail="database insert failed")

    logger.info("Stored click id=%s email=%s campaign=%s", click_id, contact_email, campaign_id)
    return {"status": "ok", "id": click_id}
