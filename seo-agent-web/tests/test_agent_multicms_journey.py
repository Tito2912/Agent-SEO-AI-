"""Project-scoped, explicitly reviewed publication from a real stored Noyaru article."""
import hashlib
import hmac
import json
import re
from contextlib import contextmanager
from datetime import date, datetime, timezone
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image
from sqlalchemy import select

from backend import app as m, cms_publication_routes as routes, agent_routes
from backend.models import AgentActionChoice, AgentPageEvent, CmsPublication, CmsPublicationConsent, IssueTask, Project
from backend.cms_content_transport import ContentTransport
from backend.cms_commun import CmsError
import test_first_verified_correction as first

journey = first.journey


def csrf(data, path=None):
    page = data["client"].get(path or f'/projects/{data["slug"]}/agent')
    assert page.status_code == 200
    return re.search(r'name="_csrf"\s+value="([^"]+)"', page.text).group(1)


def post(data, suffix, **body):
    token = csrf(data)
    return data["client"].post(f'/projects/{data["slug"]}/{suffix}',
                               data={"_csrf": token, **body}, follow_redirects=False)


def test_plan_uses_local_evidence_and_never_refreshes_search_on_get(journey, monkeypatch):
    journey["report"]()
    monkeypatch.setattr(m, "_fetch_gsc_live_items", lambda **kw: pytest.fail("GET must not call search APIs"))
    page = journey["client"].get(f'/projects/{journey["slug"]}/agent')
    assert page.status_code == 200
    assert page.headers["cache-control"] == "no-store"
    assert page.context["actions"]
    action = page.context["actions"][0]
    assert action["evidence"] and action["page_url"] == first.URL
    assert journey["stranger"].get(f'/projects/{journey["slug"]}/agent').status_code == 404
    result = post(journey, "agent/decision", action_key=action["action_key"], state="dismissed")
    assert result.status_code == 303
    refreshed = journey["client"].get(f'/projects/{journey["slug"]}/agent')
    assert all(a["action_key"] != action["action_key"] for a in refreshed.context["actions"])
    with m.DB.session() as db:
        choice = db.scalar(select(AgentActionChoice).where(AgentActionChoice.project_id == journey["project_id"]))
        assert choice.state == "dismissed"
        assert not list(db.scalars(select(IssueTask).where(IssueTask.project_id == journey["project_id"])))


def test_context_rejects_pages_outside_the_project(journey):
    result = post(journey, "agent/context", activity="Réparation de vélos", services="Entretien",
                  priority_urls="https://another.example/service")
    assert "err=" in result.headers["location"]
    with m.DB.session() as db:
        assert not (db.get(Project, journey["project_id"]).settings or {}).get("agent")


@pytest.mark.parametrize("lang, intent, source", [
    ("fr", "Intention de recherche estimée", "Requêtes observées dans Search Console"),
    ("en", "Estimated search intent", "Queries observed in Search Console"),
])
def test_agent_board_shows_the_searches_supporting_a_page_recommendation(journey, monkeypatch, lang, intent, source):
    primary, related = "comment régler les freins vélo", "comment régler les freins vélo en atelier"
    rows = [{"query": query, "page": first.URL, "impressions": impressions, "clicks": 1, "position": 13}
            for query, impressions in [(primary, 700), (related, 24)]]
    with m.DB.session() as db:
        project = db.get(Project, journey["project_id"])
        project.settings = {**(project.settings or {}), "agent": {"query_rows": rows}}
        db.commit()
    monkeypatch.setattr(m, "_fetch_gsc_live_items", lambda **kw: pytest.fail("GET must not call search APIs"))
    response = journey["client"].get(f'/projects/{journey["slug"]}/agent?lang={lang}')
    assert response.status_code == 200
    action = response.context["actions"][0]
    assert action["kind"] == "improve_existing"
    assert action["evidence"]["related_queries"] == [primary, related]
    assert all(text in response.text for text in [intent, source, primary, related])


def test_agent_board_shows_source_topics_and_uncertainty_for_an_article(journey, monkeypatch):
    title = "Réparation vélo avec freins hydrauliques"
    competitor = SimpleNamespace(status="ready", pages=[
        {"title": title, "url": "https://other.example/freins", "lang": "fr", "status_code": 200},
    ])
    with m.DB.session() as db:
        project = db.get(Project, journey["project_id"])
        project.settings = {**(project.settings or {}), "agent": {"business_context": {"activity": "réparation vélo"}}}
        db.commit()
    monkeypatch.setattr(m, "_competitor_has_access", lambda *args, **kw: True)
    monkeypatch.setattr(m, "_competitor_rows", lambda *args, **kw: [competitor])
    response = journey["client"].get(f'/projects/{journey["slug"]}/agent?lang=en')
    assert response.status_code == 200
    action = response.context["actions"][0]
    assert action["kind"] == "new_content"
    assert all(text in response.text for text in [title, "Topics observed on competitor sites", "Intent to verify"])
    scheduled = post_editorial(journey, action, operation="schedule", planned_date="2027-03-17")
    assert "msg=" in scheduled.headers["location"]
    page = journey["client"].get(f'/projects/{journey["slug"]}/agent')
    [item] = page.context["calendar"]
    assert (item["subject"], item["kind"], item["page_url"]) == (title, "new_content", "")


def editorial_actions(journey, *queries):
    rows = [{"query": topic, "page": page_url, "impressions": 700 - index, "clicks": 1, "position": 13}
            for index, (topic, page_url) in enumerate(queries)]
    with m.DB.session() as db:
        project = db.get(Project, journey["project_id"])
        project.settings = {**(project.settings or {}), "agent": {"query_rows": rows}}
        db.commit()
    return journey["client"].get(f'/projects/{journey["slug"]}/agent').context["actions"]


def post_editorial(journey, action, **body):
    form = {"action_key": action["action_key"], "subject_token": action["editorial"]["subject_token"], **body}
    return post(journey, "agent/editorial", **form)


def test_intent_review_and_calendar_work_together_without_a_remote_search_or_publication(journey, monkeypatch):
    subject = "Comment régler les freins vélo"
    [action] = editorial_actions(journey, (subject, first.URL))
    key = action["action_key"]
    monkeypatch.setattr(m, "_chercher_google", lambda *args: pytest.fail("No automatic Google lookup"))
    monkeypatch.setattr(m, "_fetch_gsc_live_items", lambda **kw: pytest.fail("Do not refresh customer search data"))
    links = ["https://examples.invalid/comparatif", "https://samples.invalid/guide"]
    result = post_editorial(journey, action, operation="review", observed_intent="comparison", source_urls="\n".join(links))
    assert result.status_code == 303 and "msg=" in result.headers["location"]
    result = post_editorial(journey, action, operation="schedule", planned_date="2027-02-12")
    assert result.status_code == 303 and "msg=" in result.headers["location"]
    result = post_editorial(journey, action, operation="schedule", planned_date="2027-02-15")
    assert result.status_code == 303 and "msg=" in result.headers["location"]
    page = journey["client"].get(f'/projects/{journey["slug"]}/agent?lang=en')
    assert all(text in page.text for text in ["Editorial calendar", "Observed intent", "Difference to review",
                                             "https://www.google.com/"])
    assert all(key != item["action_key"] for item in page.context["actions"])
    [item] = page.context["calendar"]
    assert (item["date"], item["subject"], item["page_url"]) == ("2027-02-15", subject, first.URL)
    assert item["review"]["intent"] == "comparison" and item["review"]["sources"] == links

    result = post_editorial(journey, action, operation="unschedule")
    assert result.status_code == 303 and "msg=" in result.headers["location"]
    page = journey["client"].get(f'/projects/{journey["slug"]}/agent?lang=fr')
    assert not page.context["calendar"]
    assert page.context["actions"][0]["review"]["sources"] == links
    with m.DB.session() as db:
        assert not list(db.scalars(select(IssueTask).where(IssueTask.project_id == journey["project_id"])))
        assert not list(db.scalars(select(CmsPublication).where(CmsPublication.project_id == journey["project_id"])))


def test_calendar_orders_dates_and_retains_scheduled_actions_when_source_suggestions_change(journey):
    second_url = first.URL.rstrip("/") + "/guide"
    first_action, second_action = editorial_actions(journey, ("Comment régler les freins vélo", first.URL),
                                                   ("Comparer des freins vélo", second_url))
    for action, value in [(first_action, "2027-04-20"), (second_action, "2027-03-08")]:
        result = post_editorial(journey, action, operation="schedule", planned_date=value)
        assert "msg=" in result.headers["location"]
    editorial_actions(journey)
    page = journey["client"].get(f'/projects/{journey["slug"]}/agent')
    assert [entry["key"] for entry in page.context["calendar"]] == [
        second_action["action_key"], first_action["action_key"]]
    assert [entry["date"] for entry in page.context["calendar"]] == ["2027-03-08", "2027-04-20"]


def test_stale_and_invalid_editorial_actions_do_not_create_rows(journey):
    [action] = editorial_actions(journey, ("Comment régler les freins vélo", first.URL))
    for body in [
        {"operation": "review", "observed_intent": "information", "source_urls": "javascript:alert(1)"},
        {"operation": "review", "observed_intent": "information",
         "source_urls": "https://user:password@example.invalid/page"},
        {"operation": "review", "observed_intent": "information", "source_urls": "https://example.invalid:abc/page"},
        {"operation": "review", "observed_intent": "unsupported", "source_urls": "https://example.invalid/page"},
        {"operation": "schedule", "planned_date": "2027-02-30"},
        {"operation": "schedule", "action_key": "f" * 32, "planned_date": "2027-03-01"},
    ]:
        result = post_editorial(journey, action, **body)
        assert result.status_code == 303 and "err=" in result.headers["location"]
    with m.DB.session() as db:
        assert not list(db.scalars(select(AgentPageEvent).where(AgentPageEvent.project_id == journey["project_id"])))


def test_a_different_query_for_the_same_page_does_not_inherit_the_old_intent_review(journey):
    [old] = editorial_actions(journey, ("Comment régler les freins vélo", first.URL))
    result = post_editorial(journey, old, operation="review",
                            observed_intent="information", source_urls="https://example.invalid/wheels")
    assert "msg=" in result.headers["location"]
    [new] = editorial_actions(journey, ("Acheter des pneus vélo", first.URL))
    assert new["action_key"] == old["action_key"] and new["review"] is None
    result = post_editorial(journey, old, operation="review",
                            observed_intent="information", source_urls="https://example.invalid/guide")
    assert "err=" in result.headers["location"]
    result = post_editorial(journey, old, operation="schedule", planned_date="2027-02-12")
    assert "err=" in result.headers["location"]


def test_another_account_cannot_write_to_an_editorial_calendar(journey):
    [action] = editorial_actions(journey, ("Comment régler les freins vélo", first.URL))
    stranger = journey["stranger"]
    stranger.get("/")
    result = stranger.post(f'/projects/{journey["slug"]}/agent/editorial', data={
        "action_key": action["action_key"], "subject_token": action["editorial"]["subject_token"],
        "operation": "schedule", "planned_date": "2027-02-12",
    }, headers={m._CSRF_HEADER_NAME: stranger.cookies[m._CSRF_COOKIE_NAME]}, follow_redirects=False)
    assert result.status_code == 404
    with m.DB.session() as db:
        assert not list(db.scalars(select(AgentPageEvent).where(AgentPageEvent.project_id == journey["project_id"])))


def test_a_direct_github_content_request_cannot_bypass_the_new_checkbox(journey, monkeypatch):
    monkeypatch.setattr(m, "_project_github_cfg", lambda *args: pytest.fail("No provider setup without consent"))
    token = csrf(journey)
    response = journey["client"].post(f'/api/projects/{journey["slug"]}/content/draft',
             json={"sujet": "Entretenir un vélo", "route": "/guides/velo/"},
             headers={m._CSRF_HEADER_NAME: token})
    assert response.status_code == 400 and "accord" in response.json()["error"]


def test_page_results_use_real_scoped_periods_and_exclude_change_day(journey, monkeypatch):
    @contextmanager
    def credentials(**kwargs):
        assert kwargs["user_id"] == journey["owner"]
        yield Path("fictional-credentials.json"), "test", ""
    calls = []
    def fetch(**kwargs):
        calls.append(kwargs)
        return {"ok": True, "complete": True, "dimension": "page", "filters": {"type": "web"},
                "page_url": kwargs["page_url"], "property": kwargs["property_url"],
                "start_date": kwargs["start_date"].isoformat(), "end_date": kwargs["end_date"].isoformat(),
                "rows": [{"page": kwargs["page_url"], "clicks": 10 * len(calls), "impressions": 100,
                          "position": 8.0}]}
    monkeypatch.setattr(m, "_gsc_live_credentials", credentials)
    monkeypatch.setattr(m, "_load_gsc_fetch_module", lambda: object())
    monkeypatch.setattr(m, "_gsc_property_candidates", lambda *args: ["sc-domain:atelier.example"])
    monkeypatch.setattr(agent_routes.agent_gsc, "fetch_page_period", fetch)
    monkeypatch.setattr(agent_routes.agent_gsc, "_today_pacific", lambda: date(2026, 11, 18))
    response = post(journey, "agent/results", page_url=first.URL, change_date="2026-10-01", days="7")
    assert response.status_code == 303 and "err=" not in response.headers["location"]
    assert [(c["start_date"], c["end_date"]) for c in calls] == [
        (date(2026, 9, 24), date(2026, 9, 30)), (date(2026, 10, 2), date(2026, 10, 8))]
    with m.DB.session() as db:
        result = db.scalar(select(AgentPageEvent).where(AgentPageEvent.project_id == journey["project_id"]))
        assert result.data["comparison"]["comparable"] is True
        assert result.data["comparison"]["causality"] == "not_established"
        assert result.data["change_source"] == "customer_date"
    page = journey["client"].get(f'/projects/{journey["slug"]}/agent/results')
    assert page.status_code == 200 and "2026-09-24" in page.text
    assert "10" in page.text and "20" in page.text
    assert journey["stranger"].get(f'/projects/{journey["slug"]}/agent/results').status_code == 404
    board = journey["client"].get(f'/projects/{journey["slug"]}/agent')
    assert not board.context["events"]  # A measurement is not an accepted CMS publication.


@pytest.mark.parametrize("beta_basic_auth", [False, True], ids=["normal", "preproduction"])
def test_stripe_test_receipts_are_scoped_deduplicated_and_rendered_by_search_period(
    journey, monkeypatch, beta_basic_auth,
):
    endpoint = "/stripe/prosperfactory/test-events"
    payment_link = "plink_PilotFixture"
    secret = "whsec_synthetic_pilot_fixture"
    page_url = "https://prosperfactory.com/fr/"
    preproduction_credentials = ("preproduction", "fixture-password")
    if beta_basic_auth:
        monkeypatch.setenv("BETA_BASIC_AUTH_USER", preproduction_credentials[0])
        monkeypatch.setenv("BETA_BASIC_AUTH_PASS", preproduction_credentials[1])
        journey["client"].auth = preproduction_credentials
    else:
        monkeypatch.delenv("BETA_BASIC_AUTH_USER", raising=False)
        monkeypatch.delenv("BETA_BASIC_AUTH_PASS", raising=False)
    monkeypatch.delenv("STRIPE_PROSPERFACTORY_TEST_WEBHOOK_SECRET", raising=False)
    inactive_status = 401 if beta_basic_auth else 404
    assert journey["stranger"].post(endpoint, content=b"{}").status_code == inactive_status
    monkeypatch.setenv("STRIPE_PROSPERFACTORY_TEST_PROJECT_ID", journey["project_id"])
    monkeypatch.setenv("STRIPE_PROSPERFACTORY_TEST_PAYMENT_LINK_ID", payment_link)
    monkeypatch.setenv("STRIPE_PROSPERFACTORY_TEST_WEBHOOK_SECRET", secret)
    if beta_basic_auth:
        assert journey["stranger"].get(endpoint).status_code == 401
    assert journey["stranger"].post(endpoint, content=b"{}").status_code == 400
    with m.DB.session() as db:
        db.get(Project, journey["project_id"]).base_url = "https://prosperfactory.com/"
        db.commit()

    def deliver(session_id, happened_at, *, event_type="checkout.session.completed",
                signature_secret=secret, **session_fields):
        session = {
            "object": "checkout.session", "id": session_id, "livemode": False,
            "mode": "payment", "status": "complete", "payment_status": "paid",
            "payment_link": payment_link, "client_reference_id": "pf-ebook-fr",
            "customer_details": {"email": "fictional@example.invalid"},
            **session_fields,
        }
        event = {
            "id": "evt_fixture", "object": "event", "type": event_type,
            "livemode": session["livemode"], "created": int(happened_at.timestamp()),
            "data": {"object": session},
        }
        payload = json.dumps(event).encode()
        timestamp = int(datetime.now(timezone.utc).timestamp())
        signature = hmac.new(signature_secret.encode(), f"{timestamp}.".encode() + payload, hashlib.sha256).hexdigest()
        return journey["stranger"].post(endpoint, content=payload,
                                       headers={"Stripe-Signature": f"t={timestamp},v1={signature}"})

    before = datetime(2026, 11, 10, 7, tzinfo=timezone.utc)
    after = datetime(2026, 11, 12, 12, tzinfo=timezone.utc)
    end_in_pacific = datetime(2026, 11, 19, 7, 30, tzinfo=timezone.utc)
    after_window = datetime(2026, 11, 19, 8, 15, tzinfo=timezone.utc)
    assert deliver("cs_test_bad", before, signature_secret="whsec_other_fixture").status_code == 400
    assert deliver("cs_test_actual_before", before).status_code == 200
    assert deliver("cs_test_actual_before", before).status_code == 200
    assert deliver("cs_test_actual_after", after, payment_status="unpaid").status_code == 200
    assert deliver("cs_test_actual_after", after, event_type="checkout.session.async_payment_succeeded").status_code == 200
    assert deliver("cs_test_actual_after", after, event_type="checkout.session.async_payment_succeeded").status_code == 200
    assert deliver("cs_test_boundary", end_in_pacific).status_code == 200
    assert deliver("cs_test_not_in_period", after_window).status_code == 200
    assert deliver("cs_test_wrong_source", after, client_reference_id="elsewhere").status_code == 200
    assert deliver("cs_test_wrong_link", after, payment_link="plink_OtherFixture").status_code == 200
    assert deliver("cs_live_wrong_mode", after, livemode=True).status_code == 200

    @contextmanager
    def unavailable(**kwargs):
        yield None, "", ""

    monkeypatch.setattr(m, "_gsc_live_credentials", unavailable)
    monkeypatch.setattr(agent_routes.agent_gsc, "_today_pacific", lambda: date(2026, 11, 24))
    result = post(journey, "agent/results", page_url=page_url, change_date="2026-11-11", days="7")
    assert result.status_code == 303
    page = journey["client"].get(result.headers["location"])
    assert page.status_code == 200
    assert "Commandes Stripe confirmées en mode test" in page.text
    assert list(page.context["stripe_test_totals"].values()) == [(1, 2)]
    assert "fictional@example.invalid" not in page.text
    if beta_basic_auth:
        assert journey["stranger"].get(result.headers["location"]).status_code == 401
    assert journey["stranger"].get(
        result.headers["location"], auth=preproduction_credentials if beta_basic_auth else None,
    ).status_code == 404
    with m.DB.session() as db:
        rows = list(db.scalars(select(AgentPageEvent).where(AgentPageEvent.project_id == journey["project_id"],
                                                             AgentPageEvent.kind == "stripe_test_purchase")))
        assert len(rows) == 4
        assert {row.data["day"] for row in rows} == {"2026-11-09", "2026-11-12", "2026-11-18", "2026-11-19"}
        assert all(set(row.data) == {"day", "payment_link_key"} and "cs_test" not in row.event_key for row in rows)


def conversion_form(**overrides):
    return {
        "page_url": first.URL, "source": "Rapport des formulaires", "metric": "Demandes de devis",
        "before_start": "2026-09-24", "before_end": "2026-09-30",
        "after_start": "2026-10-02", "after_end": "2026-10-08",
        "before_count": "0", "after_count": "6",
        **overrides,
    }


def test_conversions_are_saved_without_gsc_and_linked_to_matching_search_periods(journey, monkeypatch):
    @contextmanager
    def unavailable(**kwargs):
        yield None, "", ""

    monkeypatch.setattr(m, "_gsc_live_credentials", lambda **kwargs: pytest.fail("Conversion entry needs no provider"))
    monkeypatch.setattr(agent_routes.agent_gsc, "_today_pacific", lambda: date(2026, 11, 18))
    suffix = "agent/results/conversions"
    result = post(journey, suffix, **conversion_form())
    assert result.status_code == 303
    page = journey["client"].get(result.headers["location"])
    assert page.status_code == 200 and page.headers["cache-control"] == "no-store"
    assert "Demandes de devis" in page.text and "Rapport des formulaires" in page.text
    assert "<td>0</td>" in page.text and "<td>+6</td>" in page.text

    # A corrected total updates the same project/page/source/metric/period record.
    assert post(journey, suffix, **conversion_form(source="rapport des formulaires", after_count="4")).status_code == 303
    assert post(journey, suffix, **conversion_form(metric="Commandes", before_count="3", after_count="2")).status_code == 303
    separate_dates = conversion_form(
        before_start="2026-09-23", before_end="2026-09-29", after_start="2026-10-01", after_end="2026-10-07",
    )
    assert post(journey, suffix, **separate_dates).status_code == 303

    monkeypatch.setattr(m, "_gsc_live_credentials", unavailable)
    assert post(journey, "agent/results", page_url=first.URL, change_date="2026-10-01", days="7").status_code == 303
    page = journey["client"].get(f'/projects/{journey["slug"]}/agent/results?lang=en')
    assert page.status_code == 200
    assert "Conversions entered for these periods" in page.text
    assert page.text.count("Demandes de devis") == 2  # Each saved period appears once.
    assert "Change in conversions" in page.text and "<td>+4</td>" in page.text and "<td>-1</td>" in page.text
    assert len(page.context["standalone_conversions"]) == 1
    assert len(page.context["linked_conversions"][page.context["events"][0].id]) == 2
    assert journey["stranger"].get(f'/projects/{journey["slug"]}/agent/results').status_code == 404


@pytest.mark.parametrize("overrides", [
    {"page_url": "https://another.example/"},
    {"before_end": "2026-10-02"},
    {"after_end": "2026-10-10"},
    {"after_start": "9999-10-01", "after_end": "9999-10-07"},
    {"after_count": ""},
    {"after_count": "-1"},
    {"after_count": "1.5"},
    {"before_count": "10000000000"},
    {"source": " "},
], ids=["external-page", "overlap", "different-lengths", "future", "missing", "negative", "fractional", "too-large",
        "missing-source"])
def test_invalid_conversion_observations_keep_the_form_and_store_nothing(journey, overrides):
    response = post(journey, "agent/results/conversions", **conversion_form(**overrides))
    assert response.status_code == 422 and response.headers["cache-control"] == "no-store"
    assert 'id="conversions" open' in response.text and 'value="Demandes de devis"' in response.text
    assert f'action="/projects/{journey["slug"]}/agent/results" class="cms-form"' in response.text
    with m.DB.session() as db:
        assert not list(db.scalars(select(AgentPageEvent).where(AgentPageEvent.project_id == journey["project_id"])))


def test_a_recent_change_does_not_invent_results_or_call_google(journey, monkeypatch):
    monkeypatch.setattr(m, "_gsc_live_credentials", lambda **kwargs: pytest.fail("Window is too recent"))
    monkeypatch.setattr(agent_routes.agent_gsc, "_today_pacific", lambda: date(2026, 11, 18))
    response = post(journey, "agent/results", page_url=first.URL, change_date="2026-11-17", days="28")
    assert response.status_code == 303
    with m.DB.session() as db:
        result = db.scalar(select(AgentPageEvent).where(AgentPageEvent.project_id == journey["project_id"]))
        assert result.data["comparison"]["reason"] == "period_not_final"
        assert not result.data["comparison"]["before"]


def test_site_wide_webflow_publish_is_forbidden_and_shopify_has_no_customer_surface(journey, monkeypatch):
    transport = ContentTransport("webflow", {"site_id": "site-1", "token": "fictional"}, project_url=first.URL)
    with pytest.raises(CmsError):
        transport("POST", "/v2/sites/site-1/publish", {"domains": ["atelier.example"]})
    monkeypatch.setattr(routes, "bound_transport", lambda *args: pytest.fail("No Shopify connection is authorized"))
    root = f'/projects/{journey["slug"]}/content/publication'
    assert journey["client"].get(root + "?platform=shopify").status_code == 404
    assert post(journey, "content/publication/connect", platform="shopify").status_code == 404
    assert "Shopify" not in journey["client"].get(root).text
    assert routes.policy(m, "shopify")["enabled"] is False


@pytest.mark.parametrize("platform", list(routes.LABELS), ids=list(routes.LABELS))
def test_each_platform_has_a_scoped_connection_screen(journey, platform):
    path = f'/projects/{journey["slug"]}/content/publication?platform={platform}'
    page = journey["client"].get(path)
    assert page.status_code == 200 and routes.LABELS[platform] in page.text
    assert page.headers["cache-control"] == "no-store"
    assert journey["stranger"].get(path).status_code == 404
    if platform == "prestashop":
        assert "page CMS" in page.text


@pytest.fixture()
def stored_article(journey):
    versions = [{"code": "fr", "langue": "Français", "titre": "Entretenir votre vélo", "slug": "entretien-velo",
                 "adresse": "/guides/entretien-velo", "description": "Les bons gestes d’entretien.",
                 "markdown": "Un entretien adapté protège les pièces de votre vélo.", "notes": []}]
    with m.DB.session() as db:
        row = IssueTask(project_id=journey["project_id"], user_id=journey["owner"], created_by=journey["member"],
                        issue_key=m._CONTENT_ARTICLE_KEY, issue_label="Article rédigé", url="/guides/entretien-velo",
                        status="done", severity="notice", note=json.dumps({"versions": versions}, ensure_ascii=False))
        db.add(row)
        db.commit()
        return str(row.id)


def test_cms_review_shows_the_passage_and_its_source_outside_of_the_publication_preview(journey, stored_article):
    source = "https://example.invalid/pricing"
    html = f'<p>The price is $19. <a href="{source}">Price list</a>.</p><p>Results are guaranteed.</p>'
    with m.DB.session() as db:
        row = CmsPublication(project_id=journey["project_id"], task_id=stored_article,
            platform="wordpress", language="en", intent_key="editorial-review-test", state="prepared",
            data={"article": {"title": "Bike Workshop", "html": html, "slug": "bike-workshop"}, "config": {}})
        db.add(row)
        db.commit()
        publication_id = str(row.id)
    path = f'/projects/{journey["slug"]}/content/publication/{publication_id}'
    page = journey["client"].get(path + "?lang=en")
    assert page.status_code == 200 and page.headers["cache-control"] == "no-store"
    assert all(text in page.text for text in ["Passages to review before publishing", "Pricing or free offer",
                                             "Promise or guarantee", "Links cited in this passage"])
    price, promise = page.context["editorial_review"]["passages"]
    assert price["links"] == [{"url": source, "label": "Price list"}] and promise["links"] == []
    preview = journey["client"].get(path + "/preview")
    assert preview.text == html and "sandbox" in preview.headers["content-security-policy"]
    assert journey["stranger"].get(path).status_code == 404


@pytest.mark.parametrize("language", ["fr", ""], ids=["named-language", "legacy-default"])
def test_correcting_a_prepared_cms_draft_reopens_the_review_with_a_new_snapshot(journey, stored_article, monkeypatch, language):
    if not language:
        with m.DB.session() as db:
            row = db.get(IssueTask, stored_article)
            note = json.loads(row.note)
            note["versions"][0].pop("code")
            row.note = json.dumps(note, ensure_ascii=False)
            db.commit()
    calls = []

    def connection(*args):
        return {"base_url": "https://atelier.example"}, {"label": "Atelier"}

    def check(*args):
        calls.append("check")
        return object(), {"verified": True, "destinations": []}

    def unexpected_create(*args):
        pytest.fail("Neither saving nor a stale consent may write into WordPress")

    monkeypatch.setattr(routes, "connection", connection)
    monkeypatch.setattr(routes, "checked_transport", check)
    monkeypatch.setattr(routes, "get_adapter", lambda *args, **kw: SimpleNamespace(
        validate_draft=lambda draft: None, create_draft=unexpected_create))
    client = journey["client"]
    selection = {"platform": "wordpress", "version": f"{stored_article}|{language}"}
    original = post(journey, "content/publication/prepare", **selection)
    review_path = original.headers["location"]
    review = client.get(review_path)
    assert review.status_code == 200 and calls == ["check"]
    edit_path = review.context["edit_url"]
    editor = client.get(edit_path)
    assert "Modifier le brouillon" in review.text and editor.status_code == 200
    assert journey["stranger"].get(edit_path).status_code == 404
    edit_language = language or "_default"
    assert f"/edit/{edit_language}?" in edit_path
    assert client.get(edit_path.replace(f"/edit/{edit_language}?", "/edit/en?")).status_code == 404
    saved = client.post(edit_path, data={"_csrf": csrf(journey), "revision": editor.context["revision"],
        "title": "Entretenir le vélo à l’atelier",
        "markdown": "Le kit coûte 19 €. [Grille tarifaire](https://atelier.example/tarifs)."},
        follow_redirects=False)
    assert saved.status_code == 303 and calls == ["check"]
    next_page = client.get(saved.headers["location"])
    assert "Brouillon enregistré." in next_page.text
    assert f'value="{stored_article}|{language}" selected' in next_page.text

    old = client.get(review_path)
    assert "Préparer un nouvel aperçu" in old.text and "Enregistrer le brouillon dans mon CMS" not in old.text
    assert "19 €" not in client.get(review_path + "/preview").text
    suffix = "content/publication/" + review_path.rsplit("/", 1)[-1] + "/execute"
    blocked = post(journey, suffix, operation="create", approved="true")
    assert "err=" in blocked.headers["location"] and calls == ["check"]

    prepared = post(journey, "content/publication/prepare", **selection)
    new_path = prepared.headers["location"]
    assert "err=" not in new_path and new_path != review_path and calls == ["check", "check"]
    assert "19 €" in client.get(new_path + "/preview").text
    new_review = client.get(new_path)
    assert "Enregistrer le brouillon dans mon CMS" in new_review.text
    assert new_review.context["editorial_review"]["passages"][0]["links"][0]["label"] == "Grille tarifaire"

    execute = routes.workflow.execute
    def saved_after_render(database, **args):
        with m.DB.session() as db:
            row = db.get(IssueTask, stored_article)
            note = json.loads(row.note)
            note["versions"][0]["markdown"] = "Une correction arrivée entre l’aperçu et l’accord."
            row.note = json.dumps(note, ensure_ascii=False)
            db.commit()
        return execute(database, **args)

    monkeypatch.setattr(routes.workflow, "execute", saved_after_render)
    suffix = "content/publication/" + new_path.rsplit("/", 1)[-1] + "/execute"
    raced = post(journey, suffix, operation="create", approved="true")
    assert "err=" in raced.headers["location"]
    with m.DB.session() as db:
        assert db.get(CmsPublication, new_path.rsplit("/", 1)[-1]).state == "prepared"
        assert not list(db.scalars(select(CmsPublicationConsent).where(
            CmsPublicationConsent.project_id == journey["project_id"])))


def test_preparing_a_real_article_requires_separate_consent_to_retry_its_media(journey, stored_article, monkeypatch):
    image = BytesIO()
    Image.new("RGB", (8, 8)).save(image, format="WEBP")
    image_bytes = image.getvalue()
    with m.DB.session() as db:
        task = db.get(IssueTask, stored_article)
        note = json.loads(task.note)
        note["versions"][0]["markdown"] += "\n\n![Article image](images/velo.webp)"
        task.note = json.dumps(note, ensure_ascii=False)
        db.commit()
    monkeypatch.setattr(m, "_dimensions", lambda _: {"velo.webp": (8, 8)})
    monkeypatch.setattr(m, "_image_d_article", lambda *args: image_bytes)
    uploads = []

    def upload_image(**kwargs):
        uploads.append(kwargs)
        if len(uploads) == 1:
            raise CmsError("Refused", code="rights")
        return {"id": "42", "url": "https://atelier.example/images/velo.webp"}

    transport = SimpleNamespace(upload_image=upload_image)
    monkeypatch.setattr(routes, "bound_transport", lambda *args: (transport, {"verified": True}))
    monkeypatch.setattr(routes, "connection", lambda *args: ({"base_url": first.URL}, {"label": "Atelier"}))
    suffix = "content/publication/prepare"
    selection = {"platform": "wordpress", "version": stored_article + "|fr"}
    failed = post(journey, suffix, **selection, approved_media="true")
    page = journey["client"].get(failed.headers["location"])
    assert 'name="retry_media"' in page.text
    token = re.search(r'name="media_retry_snapshot" value="([^"]+)"', page.text).group(1)
    repeated = post(journey, suffix, **selection, approved_media="true", media_retry_snapshot=token)
    assert "err=" in repeated.headers["location"] and len(uploads) == 1
    succeeded = post(journey, suffix, **selection, retry_media="true", media_retry_snapshot=token)
    assert succeeded.status_code == 303 and "err=" not in succeeded.headers["location"]
    assert len(uploads) == 2 and uploads[0]["data"] == uploads[1]["data"] == image_bytes
    assert "https://atelier.example/images/velo.webp" in journey["client"].get(succeeded.headers["location"] + "/preview").text


def test_refresh_recovers_the_interrupted_draft_on_the_bound_connection(journey, stored_article, monkeypatch):
    credentials = {"base_url": first.URL}
    monkeypatch.setattr(routes, "connection", lambda *args: (credentials, {}))
    monkeypatch.setattr(routes, "bound_transport", lambda *args: (object(), {"verified": True}))
    reads = []

    def read(remote_id):
        reads.append(remote_id)
        return SimpleNamespace(id=remote_id, status="draft", revision="draft-1", url=None)

    monkeypatch.setattr(routes, "get_adapter", lambda *args, **kwargs: SimpleNamespace(read=read))
    with m.DB.session() as db:
        row = CmsPublication(project_id=journey["project_id"], task_id=stored_article,
            platform="wordpress", language="fr", intent_key="interrupted-test", state="creating",
            remote_id="42", remote_revision="draft-1", data={"article": {"title": "Article"},
                "config": {}, "connection": routes.connection_fingerprint(m, credentials), "write_phase": "answered"})
        db.add(row)
        db.commit()
        suffix = f"content/publication/{row.id}"
    review = journey["client"].get(f'/projects/{journey["slug"]}/{suffix}')
    assert "Relire le résultat dans mon CMS" in review.text
    credentials["username"] = "replacement"
    refused = post(journey, suffix + "/refresh")
    assert "err=" in refused.headers["location"] and not reads
    del credentials["username"]
    recovered = post(journey, suffix + "/refresh")
    assert "err=" not in recovered.headers["location"] and reads == ["42"]
    assert "Le brouillon est enregistré dans votre CMS" in journey["client"].get(recovered.headers["location"]).text


@pytest.mark.parametrize("receipt_page", [first.URL, None, first.OTHER], ids=["dated-receipt", "missing-receipt", "other-url"])
def test_publication_measurement_uses_its_immutable_receipt_date(journey, stored_article, monkeypatch, receipt_page):
    with m.DB.session() as db:
        publication = CmsPublication(project_id=journey["project_id"], task_id=stored_article,
            created_by=journey["member"], platform="wordpress", language="fr", intent_key="dated-publication",
            state="published", remote_url=first.URL, data={"article": {"title": "Entretien vélo"}},
            updated_at=datetime(2026, 11, 17, 12, tzinfo=timezone.utc))
        db.add(publication)
        db.flush()
        publication_id = publication.id
        if receipt_page:
            db.add(AgentPageEvent(project_id=journey["project_id"], event_key="cms:" + publication_id + ":published",
                page_url=receipt_page, kind="publication_accepted", data={"publication_id": publication_id},
                created_at=datetime(2026, 11, 15, 1, tzinfo=timezone.utc)))
        db.commit()

    current_day = date(2026, 11, 18)
    monkeypatch.setattr(agent_routes.agent_gsc, "_today_pacific", lambda: current_day)
    monkeypatch.setattr(m, "_gsc_live_credentials", lambda **kwargs: pytest.fail("No Search Console calls on GET or before the available date"))
    path = f'/projects/{journey["slug"]}/agent/results'
    page = journey["client"].get(path)
    assert page.status_code == 200 and "Entretien vélo" in page.text
    if receipt_page != first.URL:
        assert "La date de publication confirmée est indisponible." in page.text
        assert 'name="publication_id"' not in page.text
        assert post(journey, "agent/results", publication_id=publication_id, days="7").status_code == 409
        return

    tracked = page.context["tracked_publications"][0]
    assert tracked["changed"] == date(2026, 11, 14)
    assert [(window["days"], window["available_from"], window["ready"]) for window in tracked["windows"]] == [
        (7, date(2026, 11, 24), False), (28, date(2026, 12, 15), False),
    ]
    assert "2026-11-24" in page.text and "2026-12-15" in page.text
    assert 'name="publication_id"' not in page.text
    assert post(journey, "agent/results", publication_id=publication_id, days="7").status_code == 303
    with m.DB.session() as db:
        measurement = db.scalar(select(AgentPageEvent).where(AgentPageEvent.project_id == journey["project_id"],
                                                            AgentPageEvent.kind == "search_comparison"))
        assert measurement.data["change_date"] == "2026-11-14"  # Search Console uses Pacific dates.
        assert measurement.data["change_source"] == "cms_publication"

    current_day = date(2026, 11, 24)
    page = journey["client"].get(path)
    assert f'name="publication_id" value="{publication_id}"' in page.text
    assert [window["ready"] for window in page.context["tracked_publications"][0]["windows"]] == [True, False]

    @contextmanager
    def credentials(**kwargs):
        yield Path("fictional-credentials.json"), "test", ""

    def fetch(**kwargs):
        return {"ok": True, "complete": True, "dimension": "page", "filters": {"type": "web"},
                "page_url": kwargs["page_url"], "property": kwargs["property_url"],
                "start_date": kwargs["start_date"].isoformat(), "end_date": kwargs["end_date"].isoformat(), "rows": []}

    monkeypatch.setattr(m, "_gsc_live_credentials", credentials)
    monkeypatch.setattr(m, "_load_gsc_fetch_module", lambda: object())
    monkeypatch.setattr(m, "_gsc_property_candidates", lambda *args: ["sc-domain:atelier.example"])
    monkeypatch.setattr(agent_routes.agent_gsc, "fetch_page_period", fetch)
    assert post(journey, "agent/results", publication_id=publication_id, days="7").status_code == 303

    page = journey["client"].get(path + "?lang=en")
    short, long = page.context["tracked_publications"][0]["windows"]
    assert short["comparable"] and not long["ready"]
    assert f'href="#measurement-{short["event"].id}"' in page.text
    assert f'id="measurement-{short["event"].id}"' in page.text
    assert "View saved comparison" in page.text
    assert 'name="publication_id"' not in page.text
    assert journey["stranger"].get(path).status_code == 404


@pytest.mark.parametrize("platform", ["wordpress", "webflow"], ids=["wordpress", "webflow-item"])
def test_review_create_publish_is_a_complete_separate_flow(journey, stored_article, monkeypatch, platform):
    calls = []
    state = {"status": "draft", "revision": "r1"}

    class Transport:
        def __init__(self, *args, **kwargs):
            pass

        def check(self):
            return {"verified": True, "label": "Atelier", "destinations": [{"id": "collection-1", "title": "Guides"}]}

        def describe_destination(self, ident):
            assert ident == "collection-1"
            return {"fields": [{"slug": "body", "type": "RichText", "editable": True}]}

    class Adapter:
        def validate_draft(self, draft):
            from backend.cms_content_adapters.html_safe import validate_html
            validate_html(draft.html)

        def create_draft(self, draft):
            calls.append("create")
            assert "<h1>" not in draft.html
            with m.DB.session() as db:
                consent = db.scalar(select(CmsPublicationConsent).where(CmsPublicationConsent.project_id == journey["project_id"]))
                assert consent.actor_id == journey["member"] and consent.approved_at
                assert consent.targets["platform"] == platform and consent.operation == "create"
            return self.read("42")

        def read(self, remote_id):
            return SimpleNamespace(id=remote_id, status=state["status"], revision=state["revision"],
                                   url="https://atelier.example/guides/entretien-velo")

        def publish(self, remote_id, expected_revision):
            assert expected_revision == "r1"
            calls.append("publish")
            state.update(status="published", revision="r2")
            return self.read(remote_id)

    monkeypatch.setattr(routes, "ContentTransport", Transport)
    monkeypatch.setattr(routes, "connection", lambda *args: ({"base_url": "https://atelier.example", "username": "editor", "password": "fictional"}, {}))
    monkeypatch.setattr(routes, "get_adapter", lambda *args, **kwargs: Adapter())
    response = post(journey, "content/publication/prepare", platform=platform, version=stored_article + "|fr",
                    destination="collection-1", body_field="body")
    assert response.status_code == 303 and "err=" not in response.headers["location"]
    assert not calls
    review_path = response.headers["location"]
    publication_id = review_path.rsplit("/", 1)[-1]
    review = journey["client"].get(review_path)
    assert review.status_code == 200 and "brouillon" in review.text
    assert "frame-src 'self'" in review.headers["content-security-policy"]
    assert journey["stranger"].get(review_path).status_code == 404
    preview = journey["client"].get(review_path + "/preview")
    assert preview.status_code == 200 and "sandbox" in preview.headers["content-security-policy"]
    assert "noindex" in preview.headers["x-robots-tag"]
    assert journey["stranger"].get(review_path + "/preview").status_code == 404
    suffix = "content/publication/" + publication_id + "/execute"
    refused = post(journey, suffix, operation="create")
    assert "err=" in refused.headers["location"] and not calls
    assert "err=" not in post(journey, suffix, operation="create", approved="true").headers["location"]
    assert calls == ["create"]
    post(journey, suffix, operation="create", approved="true")
    assert calls == ["create"]
    assert "err=" not in post(journey, suffix, operation="publish", approved="true").headers["location"]
    assert calls == ["create", "publish"]
    with m.DB.session() as db:
        row = db.get(CmsPublication, publication_id)
        assert row.state == "published" and row.remote_id == "42"
        consents = list(db.scalars(select(CmsPublicationConsent).where(CmsPublicationConsent.publication_id == publication_id)))
        assert {consent.operation for consent in consents} == {"create", "publish"}
        assert all(consent.actor_id == journey["member"] and consent.content_digest for consent in consents)
        assert next(c for c in consents if c.operation == "publish").targets["remote_id"] == "42"
    final = journey["client"].get(review_path)
    assert "Le CMS confirme la publication" in final.text
    assert "Une nouvelle analyse" in final.text
