"""Record paid Stripe test sessions for the French ProsperFactory pilot."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from . import billing
from .cms_publication import digest
from .models import AgentPageEvent

WEBHOOK_PATH = "/stripe/prosperfactory/test-events"

_SOURCE_REFERENCE = "pf-ebook-fr"
_EVENT_KIND = "stripe_test_purchase"
_PAID_EVENT_TYPES = {"checkout.session.completed", "checkout.session.async_payment_succeeded"}
_PERIOD_FIELDS = ("before_start", "before_end", "after_start", "after_end")


@dataclass(frozen=True)
class Pilot:
    project_id: str
    payment_link_id: str
    webhook_secret: str = field(repr=False)

    def page_for(self, project) -> str | None:
        if project is None or project.id != self.project_id:
            return None
        origin = urlsplit(project.base_url)
        if (origin.scheme, origin.netloc, origin.path.rstrip("/"), origin.query, origin.fragment) != (
            "https", "prosperfactory.com", "", "", "",
        ):
            return None
        return origin._replace(path="/fr/").geturl()

    @property
    def link_key(self) -> str:
        return digest(self.payment_link_id)


def configuration() -> Pilot | None:
    project_id = os.getenv("STRIPE_PROSPERFACTORY_TEST_PROJECT_ID", "").strip()
    payment_link_id = os.getenv("STRIPE_PROSPERFACTORY_TEST_PAYMENT_LINK_ID", "").strip()
    secret = os.getenv("STRIPE_PROSPERFACTORY_TEST_WEBHOOK_SECRET", "").strip()
    if not (project_id and re.fullmatch(r"plink_[A-Za-z0-9]+", payment_link_id) and secret.startswith("whsec_")):
        return None
    return Pilot(project_id, payment_link_id, secret)


def verified_event(payload: bytes, signature: str, pilot: Pilot) -> dict:
    try:
        event = billing.stripe.Webhook.construct_event(payload, signature, pilot.webhook_secret)
    except (ValueError, billing.stripe.SignatureVerificationError):
        raise ValueError("invalid_signature") from None
    return billing._stripe_to_dict(event)


def paid_session(event: dict, pilot: Pilot) -> tuple[str, datetime] | None:
    if event.get("type") not in _PAID_EVENT_TYPES or event.get("livemode") is not False:
        return None
    data = event.get("data")
    session = data.get("object") if isinstance(data, dict) else None
    if not isinstance(session, dict) or session.get("object") != "checkout.session":
        return None
    if (session.get("livemode") is not False or session.get("mode") != "payment"
            or session.get("status") != "complete" or session.get("payment_status") != "paid"
            or session.get("payment_link") != pilot.payment_link_id
            or session.get("client_reference_id") != _SOURCE_REFERENCE):
        return None
    session_id, created = session.get("id"), event.get("created")
    if (not isinstance(session_id, str) or not re.fullmatch(r"cs_test_[a-zA-Z0-9_]{1,240}", session_id)
            or type(created) is not int or created <= 0):
        return None
    try:
        paid_at = datetime.fromtimestamp(created, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None
    return session_id, paid_at


def record_payment(db, pilot: Pilot, page_url: str, session_id: str, paid_at: datetime) -> None:
    paid_day = paid_at.astimezone(ZoneInfo("America/Los_Angeles")).date().isoformat()
    insert = postgres_insert if db.get_bind().dialect.name == "postgresql" else sqlite_insert
    statement = insert(AgentPageEvent).values(
        project_id=pilot.project_id, event_key="stripe-test:" + digest(session_id),
        page_url=page_url, kind=_EVENT_KIND, created_at=paid_at,
        data={"day": paid_day, "payment_link_key": pilot.link_key},
    )
    db.execute(statement.on_conflict_do_nothing(index_elements=["project_id", "event_key"]))


def totals_by_measurement(db, project, search_events) -> dict:
    pilot = configuration()
    page_url = pilot.page_for(project) if pilot else None
    if not page_url:
        return {}
    measured = {
        event.id: tuple(event.data.get(field) for field in _PERIOD_FIELDS)
        for event in search_events if event.page_url == page_url
    }
    measured = {
        event_id: dates for event_id, dates in measured.items()
        if all(isinstance(value, str) and value for value in dates)
    }
    if not measured:
        return {}
    day = AgentPageEvent.data["day"].as_string()
    daily = db.execute(select(day, func.count()).where(
        AgentPageEvent.project_id == project.id,
        AgentPageEvent.kind == _EVENT_KIND,
        AgentPageEvent.page_url == page_url,
        AgentPageEvent.data["payment_link_key"].as_string() == pilot.link_key,
    ).group_by(day)).all()
    return {
        event_id: (
            sum(count for key, count in daily if key and before_start <= key <= before_end),
            sum(count for key, count in daily if key and after_start <= key <= after_end),
        )
        for event_id, (before_start, before_end, after_start, after_end) in measured.items()
    }
