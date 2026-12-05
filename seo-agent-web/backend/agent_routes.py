"""One explained project plan from existing crawl/search evidence; no writes on GET."""
from __future__ import annotations

import re
import time
from datetime import date, datetime, timedelta, timezone
from urllib.parse import unquote, urlsplit
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Form, HTTPException, Request
from fastapi.responses import RedirectResponse
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from . import agent_strategy, agent_gsc, agent_results, stripe_prosperfactory
from .cms_publication import digest
from .models import AgentActionChoice, AgentPageEvent, CmsPublication, Project

router = APIRouter()

_EDITORIAL_KINDS = {"improve_existing", "new_content"}
_OBSERVED_INTENTS = {"information", "comparison", "action", "mixed"}
_CALENDAR_EVENT = "editorial_date"
_REVIEW_EVENT = "intent_review"
_CONVERSION_EVENT = "conversion_comparison"
_PERIOD_FIELDS = ("before_start", "before_end", "after_start", "after_end")
_SEARCH_WINDOWS = (7, 28)
_PUBLICATION_EVENT = "publication_accepted"


def app_module():
    from . import app
    return app


def project_page(project, value):
    try:
        root, target = urlsplit(project.base_url), urlsplit(value)
        if (target.scheme not in {"http", "https"} or target.scheme != root.scheme
                or target.hostname != root.hostname or target.port != root.port or target.username
                or target.password or target.fragment or "\\" in value or len(value) > 2048
                or any(c.isspace() or ord(c) < 32 for c in value)):
            return False
        decoded = target.path
        for _ in range(4):
            decoded = unquote(decoded)
        if any(part in {".", ".."} for part in decoded.split("/")) or "\\" in decoded:
            return False
        return not root.path.rstrip("/") or target.path.startswith(root.path.rstrip("/") + "/") or target.path == root.path.rstrip("/")
    except ValueError:
        return False


def _measurement_scope(event):
    return (event.page_url, *(event.data.get(field) for field in _PERIOD_FIELDS))


def _publication_receipt_key(publication_id):
    return f"cms:{publication_id}:published"


def _publication_day(event):
    accepted_at = event.created_at
    if accepted_at.tzinfo is None:
        accepted_at = accepted_at.replace(tzinfo=timezone.utc)
    return accepted_at.astimezone(ZoneInfo("America/Los_Angeles")).date()


def _search_dates(changed, days):
    return (
        changed - timedelta(days=days), changed - timedelta(days=1),
        changed + timedelta(days=1), changed + timedelta(days=days),
    )


def _search_available_from(after_end):
    return after_end + timedelta(days=agent_gsc.FINAL_DATA_LAG_DAYS)


def _publication_tracking(publications, receipts, search_by_scope):
    today = agent_gsc._today_pacific()
    tracking = []
    for publication in publications:
        receipt = receipts.get(_publication_receipt_key(publication.id))
        changed = _publication_day(receipt) if receipt and receipt.page_url == publication.remote_url else None
        windows = []
        if changed:
            for days in _SEARCH_WINDOWS:
                dates = _search_dates(changed, days)
                available_from = _search_available_from(dates[-1])
                scope = (publication.remote_url, *(value.isoformat() for value in dates))
                result = search_by_scope.get(scope)
                comparison = result.data.get("comparison", {}) if result else {}
                windows.append({
                    "days": days, "available_from": available_from, "ready": available_from <= today,
                    "event": result, "comparable": comparison.get("comparable") is True,
                    "failed_attempt": bool(comparison and comparison.get("reason") != "period_not_final"
                                           and not comparison.get("comparable")),
                })
        tracking.append({"publication": publication, "changed": changed, "windows": windows})
    return tracking


def _results_response(request, slug, project, *, msg="", err="", conversion_form=None, conversion_error=""):
    m = app_module()
    with m.DB.session() as db:
        history = select(AgentPageEvent).where(AgentPageEvent.project_id == project.id)
        history = history.order_by(AgentPageEvent.created_at.desc(), AgentPageEvent.id.desc()).limit(20)
        events = list(db.scalars(history.where(AgentPageEvent.kind == "search_comparison")))
        stripe_test_totals = stripe_prosperfactory.totals_by_measurement(db, project, events)
        conversions = list(db.scalars(history.where(AgentPageEvent.kind == _CONVERSION_EVENT)))
        publications = [
            publication for publication in db.scalars(select(CmsPublication).where(
                CmsPublication.project_id == project.id, CmsPublication.state == "published",
            ).order_by(CmsPublication.updated_at.desc()).limit(30))
            if publication.remote_url and project_page(project, publication.remote_url)
        ]
        receipt_keys = [_publication_receipt_key(publication.id) for publication in publications]
        receipts = {}
        if receipt_keys:
            receipts = {event.event_key: event for event in db.scalars(select(AgentPageEvent).where(
                AgentPageEvent.project_id == project.id, AgentPageEvent.kind == _PUBLICATION_EVENT,
                AgentPageEvent.event_key.in_(receipt_keys),
            ))}

    # Dates and page must match exactly. A refreshed Search Console report can share
    # the same scope, so attach each saved conversion to just the first matching card.
    search_by_scope = {}
    for event in events:
        search_by_scope.setdefault(_measurement_scope(event), event)
    linked_conversions, standalone_conversions = {}, []
    for conversion in conversions:
        search = search_by_scope.get(_measurement_scope(conversion))
        if search:
            linked_conversions.setdefault(search.id, []).append(conversion)
        else:
            standalone_conversions.append(conversion)
    tracked_publications = _publication_tracking(publications, receipts, search_by_scope)
    response = m.templates.TemplateResponse("agent_results.html", {
        "request": request, "project": project, "slug": slug, "events": events,
        "tracked_publications": tracked_publications, "msg": msg, "err": err, "linked_conversions": linked_conversions,
        "standalone_conversions": standalone_conversions, "conversion_form": conversion_form or {},
        "conversion_error": conversion_error, "stripe_test_totals": stripe_test_totals,
    }, status_code=422 if conversion_error else 200)
    response.headers["Cache-Control"] = "no-store"
    return response


# The static UX inventory reads route paths as literals.
@router.post("/stripe/prosperfactory/test-events")
async def stripe_prosperfactory_test_event(request: Request):
    pilot = stripe_prosperfactory.configuration()
    if pilot is None:
        raise HTTPException(404, "stripe_pilot_unavailable")
    signature = request.headers.get("stripe-signature")
    if not signature:
        raise HTTPException(400, "invalid_signature")
    m = app_module()
    payload = await m._buffer_body_for_downstream(request)
    try:
        event = stripe_prosperfactory.verified_event(payload, signature, pilot)
    except ValueError:
        raise HTTPException(400, "invalid_signature") from None
    paid = stripe_prosperfactory.paid_session(event, pilot)
    if paid:
        with m.DB.session() as db:
            page_url = pilot.page_for(db.get(Project, pilot.project_id))
            if not page_url:
                raise HTTPException(503, "stripe_pilot_project_unavailable")
            stripe_prosperfactory.record_payment(db, pilot, page_url, *paid)
            db.commit()
    return {"ok": True}


@router.get("/projects/{slug}/agent/results")
def agent_page_results(request: Request, slug: str, msg: str = "", err: str = ""):
    project = app_module()._db_project_or_404(request, slug)
    return _results_response(request, slug, project, msg=msg, err=err)


@router.post("/projects/{slug}/agent/results/conversions")
def agent_record_conversions(
    request: Request, slug: str, page_url: str = Form(default=""),
    source: str = Form(default=""), metric: str = Form(default=""),
    before_start: str = Form(default=""), before_end: str = Form(default=""),
    after_start: str = Form(default=""), after_end: str = Form(default=""),
    before_count: str = Form(default=""), after_count: str = Form(default=""),
):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    form = {
        "page_url": page_url, "source": source.strip(), "metric": metric.strip(),
        "before_start": before_start, "before_end": before_end, "before_count": before_count,
        "after_start": after_start, "after_end": after_end, "after_count": after_count,
    }
    error = _conversion_error(project, form)
    if error:
        return _results_response(request, slug, project, conversion_form=form, conversion_error=error)

    identity = {field: form[field] for field in _PERIOD_FIELDS}
    event_key = "conversion:" + digest({
        **identity, "page_url": page_url, "source": form["source"].casefold(), "metric": form["metric"].casefold(),
    })
    data = {
        **identity, "source": form["source"], "metric": form["metric"],
        "before_count": int(before_count), "after_count": int(after_count),
    }
    with m.DB.session() as db:
        _upsert_page_event(db, project.id, event_key, page_url, _CONVERSION_EVENT, data)
        db.commit()
    return RedirectResponse(m._path_with_flash(f"/projects/{slug}/agent/results",
                            msg="Les conversions observées ont été enregistrées."), status_code=303)


def _conversion_error(project, form):
    if not project_page(project, form["page_url"]):
        return "Choisissez une page appartenant à ce site."
    labels = (form["source"], form["metric"])
    if any(not (0 < len(label) <= 80 and label.isprintable()) for label in labels):
        return "Indiquez le nom du rapport et celui de la conversion."
    date_error = "Choisissez deux périodes terminées de même durée, sans chevauchement."
    date_values = tuple(form[field] for field in _PERIOD_FIELDS)
    if any(not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) for value in date_values):
        return date_error
    try:
        start_before, end_before, start_after, end_after = map(date.fromisoformat, date_values)
    except ValueError:
        return date_error
    if (not start_before <= end_before < start_after <= end_after < datetime.now(timezone.utc).date()
            or end_before - start_before != end_after - start_after):
        return date_error
    if any(not re.fullmatch(r"[0-9]{1,10}", form[field]) for field in ("before_count", "after_count")):
        return "Saisissez un total entier de 0 à 9 999 999 999 pour chaque période."
    return ""


@router.post("/projects/{slug}/agent/results")
def agent_measure_page(request: Request, slug: str, page_url: str = Form(default=""),
                       change_date: str = Form(default=""), days: int = Form(default=28),
                       publication_id: str = Form(default="")):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    change_source = "customer_date"
    if publication_id:
        with m.DB.session() as db:
            publication = db.get(CmsPublication, publication_id)
            if not publication or publication.project_id != project.id or publication.state != "published":
                raise HTTPException(404, "publication_not_found")
            page_url = publication.remote_url or ""
            event = db.scalar(select(AgentPageEvent).where(
                AgentPageEvent.project_id == project.id,
                AgentPageEvent.event_key == _publication_receipt_key(publication.id),
                AgentPageEvent.kind == _PUBLICATION_EVENT))
            if event is None or event.page_url != page_url:
                raise HTTPException(409, "publication_date_unavailable")
            change_date = _publication_day(event).isoformat()
            change_source = "cms_publication"
    try:
        changed = date.fromisoformat(change_date)
        if days not in _SEARCH_WINDOWS or not project_page(project, page_url):
            raise ValueError()
        before_start, before_end, after_start, after_end = _search_dates(changed, days)
        available_from = _search_available_from(after_end)
    except (ValueError, OverflowError):
        return RedirectResponse(m._path_with_flash(f"/projects/{slug}/agent/results",
                err="Choisissez une page de ce site, une date et une durée valide."), status_code=303)
    retry = m._rate_limit_retry_after(bucket="agent_page_results", subject=str(project.id), limit=10, window_s=86400)
    if isinstance(retry, int):
        return RedirectResponse(m._path_with_flash(f"/projects/{slug}/agent/results",
                err="Le nombre de mesures de la journée est atteint. Retrouvez les résultats déjà enregistrés."), status_code=303)
    comparison = {"comparable": False, "reason": "period_not_final", "before": {}, "after": {}, "changes": {}}
    _, cfg, _ = m._effective_project_crawl_settings(slug, config_path=m.DEFAULT_CONFIG if m.DEFAULT_CONFIG.exists() else None,
                                                   project_settings=project.settings or {})
    if cfg.get("enabled") is False:
        comparison["reason"] = "search_disabled"
    elif available_from <= agent_gsc._today_pacific():
        with m._gsc_live_credentials(user_id=str(project.owner_user_id), slug=slug) as (credentials, _, _):
            if credentials:
                fetch = m._load_gsc_fetch_module()
                for prop in m._gsc_property_candidates(project.base_url, str(cfg.get("property_url") or "")):
                    kwargs = {"fetch_module": fetch, "credentials_path": credentials, "property_url": prop,
                              "page_url": page_url, "search_type": str(cfg.get("search_type") or "web")}
                    before = agent_gsc.fetch_page_period(**kwargs, start_date=before_start, end_date=before_end)
                    after = agent_gsc.fetch_page_period(**kwargs, start_date=after_start, end_date=after_end)
                    change_at = datetime(changed.year, changed.month, changed.day, 12,
                                         tzinfo=ZoneInfo("America/Los_Angeles")).isoformat()
                    comparison = agent_results.compare_periods(before, after, page_url=page_url, change_at=change_at)
                    if before.get("ok") and after.get("ok"):
                        break
            else:
                comparison["reason"] = "authorization_unavailable"
    stamp = datetime.now(timezone.utc).date().isoformat()
    event_key = "gsc:" + digest({"page": page_url, "date": change_date, "days": days, "fetched": stamp})
    data = {"comparison": comparison, "change_date": change_date, "change_source": change_source, "days": days,
            "before_start": before_start.isoformat(), "before_end": before_end.isoformat(),
            "after_start": after_start.isoformat(), "after_end": after_end.isoformat(),
            "available_from": available_from.isoformat()}
    with m.DB.session() as db:
        event = db.scalar(select(AgentPageEvent).where(AgentPageEvent.project_id == project.id,
                                                      AgentPageEvent.event_key == event_key))
        if event is None:
            db.add(AgentPageEvent(project_id=project.id, event_key=event_key, page_url=page_url,
                                  kind="search_comparison", data=data))
        else:
            event.data = data
        db.commit()
    return RedirectResponse(m._path_with_flash(f"/projects/{slug}/agent/results",
                            msg="Les données disponibles pour cette page ont été enregistrées."), status_code=303)


def project_inputs(m, project):
    runs = m._runs_dir_for_user(str(project.owner_user_id))
    timestamps = m.dash.list_project_crawls(runs, project.slug)
    report = m.dash.load_report_json(runs, project.slug, timestamps[-1]) if timestamps else {}
    return report or {}


def plan(m, project, *, scheduled=()):
    settings = (project.settings or {}).get("agent") or {}
    report = project_inputs(m, project)
    topics = []
    with m.DB.session() as db:
        choices = list(db.scalars(select(AgentActionChoice).where(AgentActionChoice.project_id == project.id)))
        if m._competitor_has_access(db, user_id=str(project.owner_user_id)):
            for competitor in m._competitor_rows(db, str(project.id)):
                if competitor.status == "ready" and isinstance(competitor.pages, list):
                    topics.extend(m.competitors_mod.compare(report.get("pages") or [], competitor.pages, limit=25))
    decisions = {row.action_key: row.state for row in choices}
    decisions.update(dict.fromkeys(scheduled, "accepted"))
    return agent_strategy.recommend_actions(
        base_url=project.base_url, slug=project.slug, report=report,
        query_rows=settings.get("query_rows") or [], existing_pages=report.get("pages") or [],
        competitor_topics=topics, business_context=settings.get("business_context") or {},
        decisions=decisions, limit=3,
    )


def _editorial_records(db, project_id):
    scheduled, reviews = {}, {}
    rows = db.scalars(select(AgentPageEvent).where(
        AgentPageEvent.project_id == project_id,
        AgentPageEvent.kind.in_((_CALENDAR_EVENT, _REVIEW_EVENT)),
    ))
    for row in rows:
        key = row.event_key.split(":", 1)[-1]
        if row.kind == _CALENDAR_EVENT:
            scheduled[key] = row.data
        else:
            reviews[key] = row.data
    return scheduled, reviews


def _editorial_action(action):
    if action["kind"] not in _EDITORIAL_KINDS:
        return None
    evidence = action["evidence"]
    subject = evidence.get("query") or evidence["topic"]
    return {"key": action["action_key"], "kind": action["kind"], "title": action["title"],
            "subject": subject, "page_url": action["page_url"], "estimated_intent": evidence["intent"],
            "subject_token": digest([action["action_key"], subject])}


def _review_for(action, reviews):
    review = reviews.get(action["key"])
    return review if review and review["subject"] == action["subject"] else None


def _source_links(value):
    links = list(dict.fromkeys(line.strip() for line in value.splitlines() if line.strip()))
    if len(value) > 6146 or not 1 <= len(links) <= 3:
        raise ValueError
    for link in links:
        url = urlsplit(link)
        _ = url.port
        if (len(link) > 2048 or url.scheme not in {"http", "https"} or not url.hostname
                or url.username is not None or url.password is not None
                or any(c.isspace() for c in link) or any(ord(c) < 32 or c == "\\" for c in unquote(link))):
            raise ValueError
    return links


@router.get("/projects/{slug}/agent")
def agent_board(request: Request, slug: str, msg: str = "", err: str = ""):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    settings = (project.settings or {}).get("agent") or {}
    with m.DB.session() as db:
        events = list(db.scalars(select(AgentPageEvent).where(AgentPageEvent.project_id == project.id,
                                AgentPageEvent.kind == "publication_accepted")
                                .order_by(AgentPageEvent.created_at.desc()).limit(30)))
        publications = list(db.scalars(select(CmsPublication).where(CmsPublication.project_id == project.id)
                                      .order_by(CmsPublication.created_at.desc()).limit(20)))
        dismissed = list(db.scalars(select(AgentActionChoice).where(AgentActionChoice.project_id == project.id,
                                                                  AgentActionChoice.state == "dismissed")))
        scheduled, reviews = _editorial_records(db, project.id)
    actions = plan(m, project, scheduled=scheduled)
    for action in actions:
        editorial = _editorial_action(action)
        if editorial:
            action.update(editorial=editorial, review=_review_for(editorial, reviews))
    calendar = [{**item, "review": _review_for(item, reviews)} for item in sorted(
        scheduled.values(), key=lambda item: (item["date"], item["subject"].casefold(), item["key"])
    )]
    auto = m._reglages_contenu_auto(project.settings)
    auto_active = auto["enabled"] and m.automation_mandates.approved(project, "content_schedule")
    now = time.time()
    preparation_slots = [
        {"datetime": slot.isoformat(), "label": m._dire_creneau(slot, auto, maintenant=now)}
        for slot in m._creneaux_des_30_prochains_jours(auto, maintenant=now)
    ] if auto_active else []
    response = m.templates.TemplateResponse("agent_board.html", {
        "request": request, "project": project, "slug": slug, "actions": actions, "calendar": calendar,
        "preparation_slots": preparation_slots, "auto_schedule_active": auto_active,
        "auto_publication_mode": auto["publication"],
        "profile": settings.get("business_context") or {}, "search": settings.get("search") or {},
        "events": events, "publications": publications, "dismissed": dismissed, "msg": msg, "err": err,
    })
    response.headers["Cache-Control"] = "no-store"
    return response


def redirect(m, slug, **message):
    return RedirectResponse(m._path_with_flash(f"/projects/{slug}/agent", **message), status_code=303)


@router.post("/projects/{slug}/agent/editorial")
def agent_editorial(request: Request, slug: str, action_key: str = Form(default=""),
                    subject_token: str = Form(default=""), operation: str = Form(default=""), planned_date: str = Form(default=""),
                    observed_intent: str = Form(default=""), source_urls: str = Form(default="")):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    if (not re.fullmatch(r"[a-f0-9]{32}", action_key) or not re.fullmatch(r"[a-f0-9]{64}", subject_token)
            or operation not in {"review", "schedule", "unschedule"}):
        raise HTTPException(400, "invalid_editorial_operation")

    changed = "Cette action éditoriale a changé. Consultez les propositions actuelles."
    if operation == "unschedule":
        with m.DB.session() as db:
            result = db.execute(delete(AgentPageEvent).where(
                AgentPageEvent.project_id == project.id, AgentPageEvent.kind == _CALENDAR_EVENT,
                AgentPageEvent.event_key == f"{_CALENDAR_EVENT}:{action_key}",
                AgentPageEvent.data["subject_token"].as_string() == subject_token,
            ))
            if not result.rowcount:
                return redirect(m, slug, err=changed)
            db.commit()
        return redirect(m, slug, msg="L’action a été retirée du calendrier.")

    if operation == "review":
        try:
            sources = _source_links(source_urls)
            if observed_intent not in _OBSERVED_INTENTS:
                raise ValueError
        except ValueError:
            return redirect(m, slug, err="Choisissez une intention et indiquez un à trois liens de résultats publics.")
        kind, msg = _REVIEW_EVENT, "L’intention observée a été enregistrée."
    else:
        try:
            if len(planned_date) != 10 or date.fromisoformat(planned_date).isoformat() != planned_date:
                raise ValueError
        except ValueError:
            return redirect(m, slug, err="Choisissez une date valide pour cette action.")
        kind, msg = _CALENDAR_EVENT, "La date a été enregistrée dans le calendrier éditorial."

    with m.DB.session() as db:
        scheduled, _ = _editorial_records(db, project.id)
    action = scheduled.get(action_key)
    if action is None:
        candidate = next((item for item in plan(m, project, scheduled=scheduled)
                          if item["action_key"] == action_key), None)
        action = _editorial_action(candidate) if candidate else None
    if action is None or action["subject_token"] != subject_token:
        return redirect(m, slug, err=changed)

    data = ({**action, "date": planned_date} if kind == _CALENDAR_EVENT else
            {"subject": action["subject"], "intent": observed_intent, "sources": sources,
             "date": datetime.now(timezone.utc).date().isoformat()})
    with m.DB.session() as db:
        # Review and date have separate rows so submissions never overwrite each other.
        _upsert_page_event(db, project.id, f"{kind}:{action_key}", action["page_url"], kind, data)
        db.commit()
    return redirect(m, slug, msg=msg)


def _upsert_page_event(db, project_id, event_key, page_url, kind, data):
    insert = postgres_insert if db.get_bind().dialect.name == "postgresql" else sqlite_insert
    statement = insert(AgentPageEvent).values(
        project_id=project_id, event_key=event_key, page_url=page_url, kind=kind, data=data,
    )
    db.execute(statement.on_conflict_do_update(
        index_elements=["project_id", "event_key"],
        set_={"data": statement.excluded.data, "page_url": statement.excluded.page_url},
    ))


@router.post("/projects/{slug}/agent/context")
def agent_context(request: Request, slug: str, activity: str = Form(default=""),
                  services: str = Form(default=""), priority_urls: str = Form(default="")):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    if len(activity) > 500 or len(services) > 3000 or len(priority_urls) > 12000:
        raise HTTPException(400, "context_too_long")
    urls = [line.strip() for line in priority_urls.splitlines() if line.strip()]
    origin = urlsplit(project.base_url)
    try:
        if len(urls) > 20 or any(urlsplit(url).scheme != "https" or urlsplit(url).netloc != origin.netloc
                                or urlsplit(url).username or urlsplit(url).fragment for url in urls):
            raise ValueError()
    except ValueError:
        return redirect(m, slug, err="Choisissez au plus vingt adresses HTTPS appartenant à ce site.")
    with m.DB.session() as db:
        row = db.get(Project, project.id)
        agent = dict((row.settings or {}).get("agent") or {})
        agent["business_context"] = {"activity": activity.strip(),
            "services": [s.strip() for s in services.splitlines() if s.strip()][:30], "priority_urls": urls}
        row.settings = {**(row.settings or {}), "agent": agent}
        db.commit()
    return redirect(m, slug, msg="Vos priorités sont enregistrées.")


@router.post("/projects/{slug}/agent/decision")
def agent_decision(request: Request, slug: str, action_key: str = Form(default=""), state: str = Form(default="")):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    if not re.fullmatch(r"[a-f0-9]{32}", action_key) or state not in {"dismissed", "reset"}:
        raise HTTPException(400, "invalid_action_decision")
    with m.DB.session() as db:
        choice = db.scalar(select(AgentActionChoice).where(AgentActionChoice.project_id == project.id,
                                                          AgentActionChoice.action_key == action_key))
        if state == "reset":
            if choice:
                db.delete(choice)
        elif choice:
            choice.state = state
        else:
            db.add(AgentActionChoice(project_id=project.id, action_key=action_key, state=state,
                                     created_by=str(request.state.user.id)))
        db.commit()
    return redirect(m, slug, msg="Votre choix est enregistré.")


@router.post("/projects/{slug}/agent/refresh")
def agent_refresh(request: Request, slug: str):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    retry = m._rate_limit_retry_after(bucket="agent_search_refresh", subject=str(project.id), limit=3, window_s=3600)
    if isinstance(retry, int):
        return redirect(m, slug, err="Les données viennent d’être actualisées. Réessayez plus tard.")
    _, gsc, _ = m._effective_project_crawl_settings(slug, config_path=m.DEFAULT_CONFIG if m.DEFAULT_CONFIG.exists() else None,
                                                   project_settings=project.settings or {})
    payload = m._fetch_gsc_live_items(user_id=str(project.owner_user_id), slug=slug, base_url=project.base_url,
                                    gsc_cfg=gsc, days=28, dim="query_page", limit=1000)
    with m.DB.session() as db:
        row = db.get(Project, project.id)
        agent = dict((row.settings or {}).get("agent") or {})
        agent["search"] = {k: payload.get(k) for k in ("ok", "reason", "start_date", "end_date", "property", "data_delay_hint")}
        # A failed refresh must not silently leave stale search rows in the current plan.
        agent["query_rows"] = payload.get("items", []) if payload.get("ok") else []
        row.settings = {**(row.settings or {}), "agent": agent}
        db.commit()
    return redirect(m, slug, msg="Les données disponibles ont été actualisées." if payload.get("ok") else
                    "Search Console ne fournit pas encore de données pour ce projet.")
