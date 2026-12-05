from __future__ import annotations

import json
import hashlib
import logging
import os
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from urllib.parse import quote

from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

try:
    import stripe  # type: ignore
except Exception:  # pragma: no cover
    stripe = None  # type: ignore

try:
    from . import i18n
    from .models import BillingCustomer, BillingSubscription, UsageEvent  # type: ignore
except ImportError:  # pragma: no cover
    import i18n
    from models import BillingCustomer, BillingSubscription, UsageEvent  # type: ignore


logger = logging.getLogger("seo_agent.billing")

ACTIVE_SUB_STATUSES: set[str] = {"active", "trialing"}


class UpgradePaymentFailed(RuntimeError):
    """The prorated difference could not be collected, so the upgrade was rolled back.

    Raised instead of leaving the customer between two plans. The message is shown to them.
    """

    def __init__(self, invoice_status: str = "") -> None:
        self.invoice_status = str(invoice_status or "")
        super().__init__(
            "Le paiement de la différence a été refusé par ta banque. Ton plan n'a pas changé. "
            "Vérifie ta carte dans « Gérer l'abonnement », puis réessaie."
        )

PLAN_ORDER: dict[str, int] = {"free": 0, "solo": 1, "pro": 2, "business": 3}

def _stripe_obj_id(value: Any) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        return str(value.get("id") or "").strip()
    return str(value or "").strip()

def _json_safe(value: Any) -> Any:
    """Make a Stripe payload storable in a JSON column.

    stripe_data holds the raw response. Once _stripe_to_dict started actually returning it,
    the first real write failed with "Object of type Decimal is not JSON serializable" — the
    SDK hands back Decimal for fields like unit_amount_decimal. SQLAlchemy could not flush,
    which POISONED the session, so every later query in the same request raised
    PendingRollbackError and /billing answered 500.

    Unknown types become their string form rather than aborting the write: this column is a
    diagnostic record, and losing its exact typing is a far smaller problem than losing the
    subscription it accompanies.
    """
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _stripe_to_dict(obj: Any) -> dict[str, Any]:
    """Every Stripe response this module reads passes through here.

    It used to try `to_dict_recursive()` and swallow the failure. That method was removed in
    stripe-python 8, and StripeObject stopped subclassing dict — so on stripe 15 this returned
    {} for EVERY response, silently. The whole billing integration was inert: checkout
    reconciliation found no subscription, webhooks decoded to nothing, invoices came back
    empty. A customer paid, the plan stayed Free, and no error was recorded anywhere, because
    from the code's point of view Stripe had simply answered with nothing.

    A conversion failure is now logged instead of hidden. Reading nothing where a response was
    expected is a bug every time, and the silence is what let this survive a whole SDK major.
    """
    if not obj:
        return {}
    if isinstance(obj, dict):
        return obj
    for attempt in ("to_dict", "to_dict_recursive"):  # stripe >= 8, then older SDKs
        method = getattr(obj, attempt, None)
        if not callable(method):
            continue
        try:
            converted = method()
        except Exception as exc:
            logger.warning("[STRIPE] %s() failed on %s: %s", attempt, type(obj).__name__, exc)
            continue
        if isinstance(converted, dict):
            return converted
    logger.error(
        "[STRIPE] cannot read a %s response — the SDK API changed; billing is inert until fixed",
        type(obj).__name__,
    )
    return {}


def _env(name: str) -> str:
    return str(os.environ.get(name) or "").strip()


def stripe_enabled() -> bool:
    return bool(_env("STRIPE_SECRET_KEY")) and stripe is not None


def automatic_tax_enabled() -> bool:
    """La TVA calculee par Stripe Tax, detaillee sur chaque facture.

    Un REGLAGE, pas un defaut : tant que Stripe Tax n'est pas active dans le tableau de bord
    (adresse d'origine, immatriculation France, prix « TVA incluse »), Stripe REFUSE une session
    de paiement qui le demande — l'allumer par defaut couperait l'encaissement. Le proprietaire
    le declare (`STRIPE_AUTOMATIC_TAX=1`) une fois le tableau de bord pret : voir RUNBOOK.md.
    """
    return _env("STRIPE_AUTOMATIC_TAX").lower() in {"1", "true", "yes", "on"}


def stripe_init() -> None:
    if not stripe_enabled():
        return
    stripe.api_key = _env("STRIPE_SECRET_KEY")


def public_base_url() -> str:
    return _env("PUBLIC_BASE_URL").rstrip("/")


def plan_catalog() -> dict[str, dict[str, Any]]:
    """Central plan config (limits per metric + per-feature engine config).

    Code defaults below are the source of truth; an admin can override numbers at runtime via
    the `PLAN_CONFIG_JSON` env setting (editable in /settings/system) without a deploy. The
    `limits` map is generic — add a metric for any future paid feature and it's quota-enforced
    automatically by usage_add/ensure_within_quota. `correction` holds the AI-fix engine config
    (model + max files per PR) per plan, and `crawl` bounds a SINGLE crawl.

    On `crawl`: `max_pages_per_crawl` is DERIVED, never chosen. Requesting more pages than the
    derivation allows is not ambition, it is a crawl that provably cannot finish: it burns a
    whole worker slot, dies on the timeout, and used to be refunded in full — free for the user
    and expensive for us.

    Two independent ceilings; the cap is the smaller.

    TIME — from meta.timings on a real Render crawl (avis-invest.com, 84 pages, 2026-08-25):
    pagespeed 333.3 s, crawl 139.4 s, resources 2.1 s, discovery 1.3 s, scoring 0.6 s. Only the
    crawl phase scales with the site, so the marginal cost is 1.66 s/page and everything else is
    a 337 s fixed cost (PageSpeed is capped at 50 URLs and does not grow).

        time_cap ~= (job_timeout_s - 337) * 0.8 / 1.66

    An earlier version of this table used 6.26 s/page — a whole crawl's duration divided by its
    page count, which folds the fixed cost into every page and is wrong by 3.8x on an 84-page
    crawl. It charged customers for a cost that does not exist.

    MEMORY — PageData now costs a measured 11.3 KB of live RAM per page, down from 41.2 KB
    (shared URL strings + a slots record per link instead of a dict). Keeping the same prudence
    margin gives 16.4 KB. With SEO_AGENT_WORKER_CONCURRENCY=2, two crawls hold two page sets at
    once: 2 GB - 2 Chromium (400 MB each) - 300 MB runtime = 948 MB, i.e. ~474 MB and ~29 500
    pages per job. Every plan is TIME-bound again; business went 8 000 -> 13 000 on the back of
    that single change.

    `max_pagespeed_urls` rations the only resource in the product that is NOT ours: the Google
    PageSpeed API allows 25 000 queries/day per key, one key is shared by every customer, and
    50 URLs per crawl capped the whole platform at ~500 crawls/day. Every plan got 50 — a Free
    account received exactly the depth of Core Web Vitals a 199 EUR customer paid for, which is
    a hole in the price list before it is a quota problem. Free keeps 5 rather than 0 on
    purpose: CWV is a visible feature and a taste of it is what makes the upgrade worth buying."""
    defaults: dict[str, dict[str, Any]] = {
        "free": {
            "label": "Free",
            "price_label": "0€",
            # DEUX corrections offertes, decidees le 18/09/2026, et il faut DEUX valeurs pour
            # les donner : `ai_corrections_month` seul ne suffit pas, parce que `_correction_gate`
            # refuse sur `max_files <= 0` AVANT de regarder le moindre quota. Le plan gratuit
            # n'etait donc pas « a zero correction », il etait ferme en amont — un quota releve
            # sans toucher a `max_files` n'aurait strictement rien change, et se serait vu comme
            # une regression du produit plutot que comme un oubli de configuration.
            #
            # POURQUOI DONNER QUELQUE CHOSE. PageSpeed donne deja un avant-gout (5 URLs) parce que
            # c'est ce qui vend l'abonnement ; le correcteur n'en donnait aucun. Or c'est LUI la
            # difference du produit face a un Site Audit classique : un client qui n'a jamais vu
            # une pull request Noyaru sur son propre depot ne peut pas savoir ce qu'il acheterait.
            #
            # DEUX, et pas dix : une seule pull request peut porter plusieurs fichiers, donc deux
            # suffisent a montrer le geste complet — le diff, la branche, le corps de PR — sans
            # entamer Solo, qui en offre cent. La generosite reelle est ailleurs et elle est
            # gratuite pour nous : une reecriture DETERMINISTE n'appelle aucun modele et n'est donc
            # pas facturee au quota (voir `_correction_charge`), si bien qu'un compte gratuit
            # obtient les corrections mecaniques tant qu'il n'a pas consomme ses deux appels.
            # C'est exactement ce qu'on veut lui montrer : celles qui se mergent sans relecture.
            "limits": {"projects": 1, "pages_crawled_month": 800, "assistant_messages_month": 30, "ai_corrections_month": 2, "ai_articles_month": 0,
                       "members": 0},
            "correction": {"model": "claude-sonnet-4-6", "model_openai": "gpt-5.5",
                           "max_files": 2},
            "crawl": {"max_pages_per_crawl": 1_500, "max_pagespeed_urls": 5, "job_timeout_s": 3_600},
            "contenu": {"illustrations_par_article": 0},
            "features": ["Audit complet", "Suggestions IA (limitées)", "Exports",
                         "Corrections du code en pull request GitHub (2/mois, pour essayer)"],
        },
        "solo": {
            "label": "Solo",
            "price_label": "49€/mois",
            "limits": {
                "projects": 3,
                "members": 0,
                "pages_crawled_month": 20_000,
                "assistant_messages_month": 400,
                "backlink_searches_month": 30,
                "backlink_replies_month": 30,
                "ai_corrections_month": 100,
                "ai_articles_month": 0,
            },
            "correction": {"model": "claude-sonnet-4-6", "model_openai": "gpt-5.5",
                           "max_files": 12},
            "crawl": {"max_pages_per_crawl": 3_000, "max_pagespeed_urls": 15, "job_timeout_s": 7_200},
            "contenu": {"illustrations_par_article": 0},
            "features": ["Corrections du code en pull request GitHub (100/mois)", "Audit complet", "Suggestions IA", "Exports PDF/CSV", "Monitoring", "Opportunités backlinks"],
        },
        "pro": {
            "label": "Pro",
            "price_label": "99€/mois",
            "limits": {
                "projects": 10,
                "members": 2,
                "pages_crawled_month": 100_000,
                # RECALIBRE LE 30/09/2026 (voir Business). Au-dessus de Solo sur chaque ligne.
                "assistant_messages_month": 500,
                "backlink_searches_month": 80,
                "backlink_replies_month": 80,
                "ai_corrections_month": 250,
                "ai_articles_month": 4,
            },
            "correction": {"model": "claude-sonnet-4-6", "model_openai": "gpt-5.5",
                           "max_files": 20},
            "crawl": {"max_pages_per_crawl": 6_000, "max_pagespeed_urls": 30, "job_timeout_s": 14_400},
            "contenu": {"illustrations_par_article": 0},
            "features": ["Corrections du code en pull request GitHub (250/mois)", "Comptes d'équipe (2 collaborateurs)", "Audit complet", "Suggestions IA avancées", "Exports", "Monitoring + alertes", "Opportunités backlinks"],
        },
        "business": {
            "label": "Business",
            "price_label": "199€/mois",
            "limits": {
                "projects": 30,
                "members": 5,
                "pages_crawled_month": 300_000,
                "assistant_messages_month": 1_000,
                "backlink_searches_month": 300,
                "backlink_replies_month": 300,
                # RECALIBRE LE 30/09/2026, decision du proprietaire (« je ne peux pas risquer des
                # pertes ») : a quota plein, 900 corrections en Opus coutaient 78 a 256 EUR pour
                # 166 EUR HT. Regle : aucun plan payant sous 40 % de marge dans le PIRE cas (tous
                # les quotas, gros fichiers uniquement), ~77 % en usage plein ordinaire — et
                # rentable meme si les couts reels depassaient l'estimation de 50 %. Business
                # passe sur Sonnet comme les autres et se distingue par le volume ; il reste
                # au-dessus de Pro (400 contre 250) — il etait tombe une fois a 150, sous Pro.
                # Les mesures reelles (/settings/operations) diront s'il faut RELEVER ces quotas.
                "ai_corrections_month": 400,
                "ai_articles_month": 12,
            },
            "correction": {"model": "claude-sonnet-4-6", "model_openai": "gpt-5.5",
                           "max_files": 40},
            "crawl": {"max_pages_per_crawl": 13_000, "max_pagespeed_urls": 50, "job_timeout_s": 28_800},
            "contenu": {"illustrations_par_article": 4},
            "features": ["Corrections du code en pull request GitHub (400/mois)", "Comptes d'équipe (5 collaborateurs)", "Audit complet", "Suggestions IA avancées", "Exports", "Monitoring + alertes", "Opportunités backlinks"],
        },
    }
    _apply_plan_config_override(defaults)
    return defaults


def _apply_plan_config_override(defaults: dict[str, dict[str, Any]]) -> None:
    """Admin-tunable override: PLAN_CONFIG_JSON (env) deep-merges onto code defaults.

    Shape: {"<plan>": {"limits": {"<metric>": <int>}, "correction": {"model": "...", "max_files": <int>}}}.
    Only numbers/known fields are merged; invalid JSON is ignored (defaults stand)."""
    raw = (os.environ.get("PLAN_CONFIG_JSON") or "").strip()
    if not raw:
        return
    try:
        ov = json.loads(raw)
    except Exception:
        return
    if not isinstance(ov, dict):
        return
    for plan_key, pv in ov.items():
        if plan_key not in defaults or not isinstance(pv, dict):
            continue
        lim = pv.get("limits")
        if isinstance(lim, dict):
            for m, v in lim.items():
                if isinstance(v, (int, float)) and not isinstance(v, bool):
                    defaults[plan_key]["limits"][str(m)] = int(v)
        crawl = pv.get("crawl")
        if isinstance(crawl, dict):
            for k in ("max_pages_per_crawl", "job_timeout_s", "max_pagespeed_urls"):
                v = crawl.get(k)
                if isinstance(v, (int, float)) and not isinstance(v, bool) and int(v) > 0:
                    defaults[plan_key].setdefault("crawl", {})[k] = int(v)
        contenu = pv.get("contenu")
        if isinstance(contenu, dict):
            v = contenu.get("illustrations_par_article")
            if isinstance(v, (int, float)) and not isinstance(v, bool) and int(v) >= 0:
                defaults[plan_key].setdefault("contenu", {})["illustrations_par_article"] = int(v)
        corr = pv.get("correction")
        if isinstance(corr, dict):
            for cle in ("model", "model_openai"):
                if cle in corr:
                    defaults[plan_key].setdefault("correction", {})[cle] = str(corr[cle])
            if isinstance(corr.get("max_files"), (int, float)) and not isinstance(corr.get("max_files"), bool):
                defaults[plan_key].setdefault("correction", {})["max_files"] = int(corr["max_files"])


def illustrations_par_article(plan_key: str) -> int:
    """Combien d'illustrations IA un article de ce plan peut porter (0 : aucune).

    Decision du proprietaire, 02/11/2026 : Business seulement. Pro etait deja a 41 % de marge
    dans le pire cas ; quatre illustrations par article le faisaient tomber a 38,8 %, sous la
    regle des 40 %. Images importees, graphiques et captures ne coutent presque rien et restent
    ouverts a tous les plans qui redigent.
    """
    cat = plan_catalog()
    plan = cat.get(str(plan_key or "").strip().lower()) or cat.get("free", {})
    contenu = plan.get("contenu") if isinstance(plan, dict) else None
    return max(0, int((contenu or {}).get("illustrations_par_article") or 0))


def correction_config_for_plan(plan_key: str) -> dict[str, Any]:
    """Per-plan AI-fix engine config (model + max_files/PR), with override applied."""
    cat = plan_catalog()
    plan = cat.get(str(plan_key or "").strip().lower()) or cat.get("free", {})
    corr = plan.get("correction") if isinstance(plan, dict) else None
    if isinstance(corr, dict):
        return {"model": str(corr.get("model") or ""),
                "model_openai": str(corr.get("model_openai") or ""),
                "max_files": int(corr.get("max_files") or 0)}
    return {"model": "", "model_openai": "", "max_files": 0}


def openai_peer_for_model(anthropic_model: str) -> str:
    """Le modele OpenAI de MEME PALIER que ce modele Anthropic.

    LE REPLI DOIT ETRE DE QUALITE EGALE — decision du proprietaire, 21/09/2026. Jusque-la le
    palier disparaissait avec le fournisseur : `model_override` n'etait honore que du cote
    Anthropic, et tout le monde, du forfait Gratuit au Business, retombait sur le meme modele.

    La correspondance vit dans le CATALOGUE, pas dans le code d'appel : c'est deja lui qui
    repond a « qu'est-ce que ce forfait obtient », et il se regle sans deploiement par
    `PLAN_CONFIG_JSON`. Un nom de modele vieillit ; une table qu'on ne peut changer qu'en
    deployant vieillit mal.

    Un modele inconnu — surcharge d'environnement, catalogue modifie — rend le pair du palier
    STANDARD, jamais rien. Rendre "" ferait taire le repli entier, et une panne vaut mieux
    qu'une degradation muette seulement quand elle est CHOISIE, pas quand elle est accidentelle.
    """
    cat = plan_catalog()
    vise = str(anthropic_model or "").strip()
    for plan in cat.values():
        corr = plan.get("correction") if isinstance(plan, dict) else None
        if isinstance(corr, dict) and str(corr.get("model") or "").strip() == vise and vise:
            return str(corr.get("model_openai") or "").strip()
    standard = (cat.get("pro") or {}).get("correction") or {}
    return str(standard.get("model_openai") or "").strip()


def crawl_config_for_plan(plan_key: str) -> dict[str, int]:
    """Per-plan bounds for a single crawl (max pages + job timeout), with override applied."""
    cat = plan_catalog()
    plan = cat.get(str(plan_key or "").strip().lower()) or cat.get("free", {})
    crawl = plan.get("crawl") if isinstance(plan, dict) else None
    if not isinstance(crawl, dict):
        crawl = (cat.get("free", {}) or {}).get("crawl") or {}
    return {
        "max_pages_per_crawl": int(crawl.get("max_pages_per_crawl") or 450),
        "job_timeout_s": int(crawl.get("job_timeout_s") or 3_600),
        "max_pagespeed_urls": int(crawl.get("max_pagespeed_urls") or 5),
    }


def price_id_for_plan(plan_key: str) -> str:
    k = (plan_key or "").strip().lower()
    if k == "solo":
        return _env("STRIPE_PRICE_ID_SOLO")
    if k == "pro":
        return _env("STRIPE_PRICE_ID_PRO")
    if k == "business":
        return _env("STRIPE_PRICE_ID_BUSINESS")
    return ""


def plan_for_price_id(price_id: str) -> str:
    pid = (price_id or "").strip()
    if not pid:
        return ""
    if pid == _env("STRIPE_PRICE_ID_SOLO"):
        return "solo"
    if pid == _env("STRIPE_PRICE_ID_PRO"):
        return "pro"
    if pid == _env("STRIPE_PRICE_ID_BUSINESS"):
        return "business"
    return ""

def plan_rank(plan_key: str) -> int:
    return int(PLAN_ORDER.get(str(plan_key or "").strip().lower(), 0))


def _stripe_subscription_item_id(stripe_subscription: dict[str, Any]) -> str:
    items = stripe_subscription.get("items") if isinstance(stripe_subscription.get("items"), dict) else {}
    data = items.get("data") if isinstance(items.get("data"), list) else []
    if data and isinstance(data[0], dict):
        return str(data[0].get("id") or "").strip()
    return ""


def _stripe_subscription_price_id(stripe_subscription: dict[str, Any]) -> str:
    items = stripe_subscription.get("items") if isinstance(stripe_subscription.get("items"), dict) else {}
    data = items.get("data") if isinstance(items.get("data"), list) else []
    if data and isinstance(data[0], dict):
        price = data[0].get("price") if isinstance(data[0].get("price"), dict) else {}
        return str(price.get("id") or "").strip()
    return ""


def _period_key(dt: datetime | None = None) -> str:
    now = dt or datetime.now(UTC)
    return f"{now.year:04d}-{now.month:02d}"


def usage_add(db: Session, *, user_id: str, metric: str, amount: int,
              meta: dict[str, Any] | None = None, commit: bool = True, period: str | None = None) -> None:
    uid = (user_id or "").strip()
    m = (metric or "").strip()
    if not uid or not m or not isinstance(amount, int) or amount == 0:
        return
    ev = UsageEvent(user_id=uid, period=period or _period_key(), metric=m, amount=int(amount), meta=meta or {})
    db.add(ev)
    if commit:
        db.commit()


def usage_sum(db: Session, *, user_id: str, metric: str, period: str | None = None) -> int:
    uid = (user_id or "").strip()
    m = (metric or "").strip()
    p = (period or "").strip() or _period_key()
    if not uid or not m:
        return 0
    total = db.scalar(
        select(func.coalesce(func.sum(UsageEvent.amount), 0)).where(
            UsageEvent.user_id == uid, UsageEvent.period == p, UsageEvent.metric == m
        )
    )
    try:
        return int(total or 0)
    except Exception:
        return 0


def _billing_customer(db: Session, *, user_id: str) -> BillingCustomer | None:
    uid = (user_id or "").strip()
    if not uid:
        return None
    return db.scalar(select(BillingCustomer).where(BillingCustomer.user_id == uid))


def stripe_customer_id(db: Session, *, user_id: str) -> str:
    row = _billing_customer(db, user_id=user_id)
    return str(row.stripe_customer_id or "").strip() if row else ""


def cancel_and_purge_customer(db: Session, *, user_id: str) -> dict[str, Any]:
    uid = (user_id or "").strip()
    if not uid:
        return {"customer_id": "", "subscriptions_seen": 0, "subscriptions_canceled": 0, "customer_deleted": 0}

    row = _billing_customer(db, user_id=uid)
    customer_id = str(getattr(row, "stripe_customer_id", "") or "").strip()
    sub_rows = list(db.scalars(select(BillingSubscription).where(BillingSubscription.user_id == uid)))
    sub_ids = {
        str(getattr(sub, "stripe_subscription_id", "") or "").strip()
        for sub in sub_rows
        if str(getattr(sub, "stripe_subscription_id", "") or "").strip()
    }
    if not customer_id and not sub_ids:
        return {"customer_id": "", "subscriptions_seen": 0, "subscriptions_canceled": 0, "customer_deleted": 0}

    stripe_init()
    if not stripe_enabled():
        raise RuntimeError("stripe_not_configured")

    sub_status_by_id: dict[str, str] = {}
    if customer_id:
        try:
            remote_subs = stripe.Subscription.list(customer=customer_id, status="all", limit=100)  # type: ignore[attr-defined]
            remote_subs_dict = _stripe_to_dict(remote_subs)
            for item in remote_subs_dict.get("data") if isinstance(remote_subs_dict.get("data"), list) else []:
                if not isinstance(item, dict):
                    continue
                remote_id = str(item.get("id") or "").strip()
                if remote_id:
                    sub_ids.add(remote_id)
                    sub_status_by_id[remote_id] = str(item.get("status") or "").strip().lower()
        except Exception as e:
            if not sub_ids:
                raise RuntimeError(f"stripe_subscription_list_failed:{type(e).__name__}:{str(e)[:160]}") from e

    canceled = 0
    for sub_id in sorted(sub_ids):
        if sub_status_by_id.get(sub_id) in {"canceled", "incomplete_expired"}:
            continue
        try:
            stripe.Subscription.cancel(sub_id)  # type: ignore[attr-defined]
            canceled += 1
        except Exception as e:
            raise RuntimeError(f"stripe_subscription_cancel_failed:{sub_id}:{type(e).__name__}:{str(e)[:160]}") from e

    customer_deleted = 0
    if customer_id:
        try:
            stripe.Customer.delete(customer_id)  # type: ignore[attr-defined]
            customer_deleted = 1
        except Exception as e:
            raise RuntimeError(f"stripe_customer_delete_failed:{customer_id}:{type(e).__name__}:{str(e)[:160]}") from e

    return {
        "customer_id": customer_id,
        "subscriptions_seen": len(sub_ids),
        "subscriptions_canceled": canceled,
        "customer_deleted": customer_deleted,
    }


# La langue des factures, reçus et e-mails de Stripe : celle du client, sinon l'anglais. La
# premiere facture de test du 30/09/2026 est sortie en anglais (« Invoice », « Bill to ») pour une
# societe francaise qui vend aussi a des particuliers. Le produit n'existe qu'en francais.
LANGUE_CLIENT = ["fr-FR"]


def _client_en_francais(customer_id: str) -> None:
    """Met un client DEJA cree en francais. Jamais bloquant : une facture en anglais vaut mieux
    qu'un paiement refuse, et l'echec est journalise."""
    try:
        stripe.Customer.modify(customer_id, preferred_locales=LANGUE_CLIENT)  # type: ignore[attr-defined]
    except Exception as e:
        logger.warning("[STRIPE] langue du client %s non fixee (%s: %s) : factures en anglais",
                       customer_id, type(e).__name__, e)


def get_or_create_stripe_customer(db: Session, *, user_id: str, email: str) -> str:
    stripe_init()
    if not stripe_enabled():
        raise RuntimeError("stripe_not_configured")

    uid = (user_id or "").strip()
    if not uid:
        raise RuntimeError("missing_user_id")

    existing = _billing_customer(db, user_id=uid)
    if existing and str(existing.stripe_customer_id or "").strip():
        return str(existing.stripe_customer_id).strip()

    customer = stripe.Customer.create(  # type: ignore[attr-defined]
        email=(email or "").strip(), metadata={"user_id": uid}, preferred_locales=LANGUE_CLIENT)
    cust_id = str(getattr(customer, "id", "") or "").strip()
    if not cust_id:
        raise RuntimeError("stripe_customer_create_failed")

    row = BillingCustomer(user_id=uid, stripe_customer_id=cust_id)
    db.add(row)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        row2 = _billing_customer(db, user_id=uid)
        if row2 and str(row2.stripe_customer_id or "").strip():
            return str(row2.stripe_customer_id).strip()
        raise
    return cust_id


def _client_introuvable(e: Exception) -> bool:
    return isinstance(e, stripe.InvalidRequestError) and getattr(e, "code", "") == "resource_missing"


def client_stripe_valide(db: Session, *, user_id: str, email: str) -> str:
    """Le client Stripe de ce compte, qui EXISTE dans le mode des cles en service.

    La correspondance compte -> client s'ecrit des le premier clic sur « Choisir », avant tout
    paiement. Apres la bascule test -> reel, celles ecrites pendant les essais designent des
    clients que le compte reel ne connait pas : paiement et portail echouaient en « No such
    customer » (vu en preparant la bascule, 30/09/2026 — le compte du proprietaire en portait
    une). On verifie donc avant d'envoyer quelqu'un chez Stripe ; introuvable, le client est
    recree et la correspondance remplacee. Toute AUTRE erreur remonte : recreer sur une panne
    reseau fabriquerait des doublons."""
    uid = (user_id or "").strip()
    cid = get_or_create_stripe_customer(db, user_id=uid, email=email)
    try:
        client = _stripe_to_dict(stripe.Customer.retrieve(cid))  # type: ignore[attr-defined]
        if not client.get("deleted"):
            return cid
    except Exception as e:
        if not _client_introuvable(e):
            raise
    logger.warning("[STRIPE] client %s introuvable avec les cles en service (test/reel) : recree pour le compte %s",
                   cid, uid)
    nouveau = stripe.Customer.create(  # type: ignore[attr-defined]
        email=(email or "").strip(), metadata={"user_id": uid}, preferred_locales=LANGUE_CLIENT)
    nid = str(getattr(nouveau, "id", "") or "").strip()
    if not nid:
        raise RuntimeError("stripe_customer_create_failed")
    upsert_customer_mapping(db, user_id=uid, stripe_customer_id=nid)
    return nid


# Un abonnement qui a depasse sa fin de periode de plus que cela sans nouvelle de Stripe.
_MARGE_PERIME = timedelta(days=2)


def cloturer_si_fantome(db: Session, *, row: BillingSubscription) -> str:
    """Un abonnement « actif » dont la periode est finie depuis des jours, sans webhook.

    Vu le 30/09/2026 apres le passage des cles Stripe en reel : le compte administrateur
    affichait « Pro · actif, renouvellement le 11/06/2026 » — un abonnement du mode TEST, que les
    cles reelles ne voient plus et qu'aucun webhook ne mettra jamais a jour. Il restait actif pour
    toujours, et son plan comptait partout (quotas, releve des couts). Meme cas si des webhooks se
    perdent en production.

    On relit l'abonnement chez Stripe : connu, il est remis a jour ; INCONNU (resource_missing), il
    est clos. Toute autre erreur remonte : une panne ne doit rien clore. Rend « a_jour », « resynchronise »,
    « clos »."""
    if str(getattr(row, "status", "") or "").lower() not in ACTIVE_SUB_STATUSES:
        return "a_jour"
    donnees = row.stripe_data if isinstance(row.stripe_data, dict) else {}
    fin = lire_abonnement(donnees)["fin"] or row.current_period_end
    if fin is not None and fin.tzinfo is None:
        fin = fin.replace(tzinfo=UTC)
    if fin is None or fin > datetime.now(UTC) - _MARGE_PERIME:
        return "a_jour"
    sid = str(row.stripe_subscription_id or "").strip()
    try:
        sync_subscription_from_stripe(db, stripe_subscription_id=sid)
        return "resynchronise"
    except Exception as e:
        if not (isinstance(e, stripe.InvalidRequestError) and getattr(e, "code", "") == "resource_missing"):
            raise
    row.status = "canceled"
    row.cancel_at_period_end = False
    db.add(row)
    db.commit()
    logger.warning("[STRIPE] abonnement %s introuvable avec les cles en service, periode finie le %s : clos "
                   "(compte %s)", sid, fin.date().isoformat(), row.user_id)
    return "clos"


def balayer_abonnements_fantomes(db: Session, *, limit: int = 200) -> dict[str, int]:
    """Le meme controle pour tous les abonnements actifs dont la periode est finie."""
    compte = {"a_jour": 0, "resynchronise": 0, "clos": 0, "erreur": 0}
    if not stripe_enabled():
        return compte
    stripe_init()
    lignes = list(db.scalars(select(BillingSubscription).where(
        BillingSubscription.status.in_(sorted(ACTIVE_SUB_STATUSES))).limit(limit)))
    for row in lignes:
        try:
            compte[cloturer_si_fantome(db, row=row)] += 1
        except Exception as e:
            compte["erreur"] += 1
            db.rollback()
            logger.warning("[STRIPE] abonnement %s non verifie : %s: %s", row.stripe_subscription_id,
                           type(e).__name__, e)
    return compte


def upsert_customer_mapping(db: Session, *, user_id: str, stripe_customer_id: str) -> None:
    uid = (user_id or "").strip()
    cid = (stripe_customer_id or "").strip()
    if not uid or not cid:
        return
    existing = _billing_customer(db, user_id=uid)
    if existing:
        if str(existing.stripe_customer_id or "").strip() != cid:
            existing.stripe_customer_id = cid
            db.add(existing)
            db.commit()
        return
    row = BillingCustomer(user_id=uid, stripe_customer_id=cid)
    db.add(row)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()


def _user_id_for_customer(db: Session, *, stripe_customer_id: str) -> str:
    cid = (stripe_customer_id or "").strip()
    if not cid:
        return ""
    row = db.scalar(select(BillingCustomer).where(BillingCustomer.stripe_customer_id == cid))
    return str(row.user_id or "").strip() if row else ""


def subscription_order():
    """Shared, deterministic recency order for access checks and account counters."""
    return (BillingSubscription.updated_at.desc(), BillingSubscription.created_at.desc(), BillingSubscription.id.desc())


def subscription_for_user(db: Session, *, user_id: str) -> BillingSubscription | None:
    uid = (user_id or "").strip()
    if not uid:
        return None
    # Prefer an active subscription when present.
    sub = db.scalar(
        select(BillingSubscription)
        .where(BillingSubscription.user_id == uid, BillingSubscription.status.in_(sorted(ACTIVE_SUB_STATUSES)))
        .order_by(*subscription_order())
    )
    if sub:
        return sub
    return db.scalar(
        select(BillingSubscription).where(BillingSubscription.user_id == uid).order_by(*subscription_order())
    )


def effective_plan_key(db: Session, *, user_id: str) -> str:
    return plan_key_for_subscription(subscription_for_user(db, user_id=user_id))


def plan_key_for_subscription(sub) -> str:
    """Resolve existing access without querying Stripe; shared with aggregate reporting."""
    if not sub:
        return "free"
    status = str(getattr(sub, "status", "") or "").strip().lower()
    if status not in ACTIVE_SUB_STATUSES:
        return "free"
    plan_key = str(getattr(sub, "plan_key", "") or "").strip().lower()
    if plan_key in plan_catalog():
        return plan_key
    # Fallback: derive from price id.
    derived = plan_for_price_id(str(getattr(sub, "stripe_price_id", "") or ""))
    return derived if derived in plan_catalog() else "free"


def has_test_feature_access(user_id: str) -> bool:
    """Check the account configured by the operator, independently of staff privileges."""
    configured_id = _env("NOYARU_TEST_FEATURE_ACCOUNT_ID")
    return bool(configured_id and configured_id == str(user_id or "").strip())


def feature_plan_key(db: Session, *, user_id: str) -> str:
    """Return the feature tier without changing the account's Stripe subscription."""
    if has_test_feature_access(user_id):
        return "business"
    return effective_plan_key(db, user_id=user_id)


def plan_limits(db: Session, *, user_id: str) -> dict[str, int]:
    plan_key = effective_plan_key(db, user_id=user_id)
    cat = plan_catalog()
    limits = (cat.get(plan_key, {}) or {}).get("limits")
    if not isinstance(limits, dict):
        return {}
    if has_test_feature_access(user_id):
        return {
            key: 0 if key == "projects" or key.endswith("_month") else value
            for key, value in limits.items()
        }
    return dict(limits)


def remaining_quota(db: Session, *, user_id: str, metric: str) -> int | None:
    limits = plan_limits(db, user_id=user_id)
    m = (metric or "").strip()
    if not m:
        return None
    limit = limits.get(m)
    if not isinstance(limit, int) or limit <= 0:
        return None
    used = usage_sum(db, user_id=user_id, metric=m)
    return max(0, int(limit) - int(used))


def ensure_within_quota(db: Session, *, user_id: str, metric: str, planned_amount: int) -> tuple[bool, int | None]:
    if metric == 'pages_crawled_month' and int(planned_amount) > 0:
        # All page reservations share this short transaction lock, including the
        # existing manual/batch routes. Release occurs at their ledger commit.
        dialect = db.get_bind().dialect.name
        if dialect == 'postgresql':
            digest = hashlib.sha256(('noyaru-page-quota:'+str(user_id)).encode()).digest()
            db.execute(text('SELECT pg_advisory_xact_lock(:key)'),
                       {'key':int.from_bytes(digest[:8], 'big', signed=True)})
        elif dialect == 'sqlite':
            connection = db.connection()
            if not connection.connection.driver_connection.in_transaction:
                connection.exec_driver_sql('BEGIN IMMEDIATE')
    remaining = remaining_quota(db, user_id=user_id, metric=metric)
    if remaining is None:
        return True, None
    need = max(0, int(planned_amount))
    return remaining >= need, remaining


def sync_subscription_from_stripe(db: Session, *, stripe_subscription_id: str) -> BillingSubscription | None:
    stripe_init()
    if not stripe_enabled():
        return None
    sid = (stripe_subscription_id or "").strip()
    if not sid:
        return None
    sub = _stripe_to_dict(stripe.Subscription.retrieve(sid))  # type: ignore[attr-defined]
    return upsert_subscription(db, stripe_subscription=sub)


def _tracer_le_plan(db: Session, *, user_id: str, sid: str, avant: str) -> None:
    """Dit ce que l'abonnement a change, ET quand il n'a rien change.

    Les deux sont utiles et c'est le second qui manquait : « l'evenement est arrive et le plan
    n'a pas bouge » est un diagnostic, pas un silence. Le 27/09/2026, entre « le webhook a ete
    rejete » et « il a ete traite sans effet », il n'y avait aucun moyen de trancher.
    """
    try:
        apres = effective_plan_key(db, user_id=user_id)
    except Exception:
        return
    if apres != avant:
        logger.info("[STRIPE] plan %s -> %s (user %s, abonnement %s)", avant, apres, user_id, sid)
    else:
        logger.info("[STRIPE] plan INCHANGE (%s) apres mise a jour de l'abonnement %s (user %s)",
                    avant, sid, user_id)

def _date_stripe(brut: Any) -> datetime | None:
    try:
        v = int(brut)
    except Exception:
        return None
    return datetime.fromtimestamp(v, tz=UTC) if v > 0 else None


def lire_abonnement(sub: dict[str, Any]) -> dict[str, Any]:
    """La periode et la resiliation d'un abonnement Stripe, quelle que soit la version d'API.

    Depuis l'API 2025-03-31 (« basil » ; le SDK epingle 2026-05-27.dahlia), `current_period_*`
    n'est plus porte par l'abonnement mais par ses ARTICLES, et le portail enregistre une
    resiliation en fin de periode dans `cancel_at` en laissant `cancel_at_period_end` a faux.
    Ne lire que les champs d'avant laissait la page Abonnement sans date de renouvellement, et
    sans trace d'une resiliation pourtant confirmee par e-mail (30/09/2026, premier essai reel du
    bouton « Resilier » : les tests, eux, construisaient l'ANCIENNE forme)."""
    articles = sub.get("items") if isinstance(sub.get("items"), dict) else {}
    lignes = articles.get("data") if isinstance(articles.get("data"), list) else []
    premier = lignes[0] if lignes and isinstance(lignes[0], dict) else {}
    debut = _date_stripe(sub.get("current_period_start")) or _date_stripe(premier.get("current_period_start"))
    fin = _date_stripe(sub.get("current_period_end")) or _date_stripe(premier.get("current_period_end"))
    cancel_at = _date_stripe(sub.get("cancel_at"))
    resilie = bool(sub.get("cancel_at_period_end")) or cancel_at is not None
    return {"debut": debut, "fin": fin, "cancel_at": cancel_at, "resilie": resilie}


def vue_abonnement(row: Any) -> dict[str, Any]:
    """Ce que la page Abonnement affiche, relu dans l'objet Stripe STOCKE autant que dans les
    colonnes : une ligne ecrite avant la correction de `lire_abonnement` se lit juste tout de
    suite, sans attendre le prochain webhook."""
    donnees = getattr(row, "stripe_data", None)
    donnees = donnees if isinstance(donnees, dict) else {}
    statut = str(getattr(row, "status", "") or donnees.get("status") or "").strip().lower()
    if statut in {"canceled", "incomplete_expired"}:
        # TERMINE : plus de renouvellement a annoncer. Une annulation immediate efface `cancel_at`
        # et garde la fin de la periode payee — la page affichait « Prochain renouvellement » sur
        # un abonnement annule (30/09/2026). La date utile est celle ou il s'est arrete.
        return {"resilie": False, "termine": True,
                "date": _date_stripe(donnees.get("ended_at")) or _date_stripe(donnees.get("canceled_at"))}
    lu = lire_abonnement(donnees)
    resilie = lu["resilie"] or bool(getattr(row, "cancel_at_period_end", False))
    fin = lu["fin"] or getattr(row, "current_period_end", None)
    return {"resilie": resilie, "termine": False, "date": (lu["cancel_at"] or fin) if resilie else fin}


def upsert_subscription(db: Session, *, stripe_subscription: dict[str, Any]) -> BillingSubscription | None:
    sid = str(stripe_subscription.get("id") or "").strip()
    cid = str(stripe_subscription.get("customer") or "").strip()
    if not sid or not cid:
        return None

    meta = stripe_subscription.get("metadata") if isinstance(stripe_subscription.get("metadata"), dict) else {}
    uid = str(meta.get("user_id") or "").strip() or _user_id_for_customer(db, stripe_customer_id=cid)
    if not uid:
        return None

    price_id = ""
    items = stripe_subscription.get("items") if isinstance(stripe_subscription.get("items"), dict) else {}
    data = items.get("data") if isinstance(items.get("data"), list) else []
    if data and isinstance(data[0], dict):
        price = data[0].get("price") if isinstance(data[0].get("price"), dict) else {}
        price_id = str(price.get("id") or "").strip()

    plan_key = plan_for_price_id(price_id) or str(meta.get("plan_key") or "").strip().lower()
    if plan_key not in plan_catalog():
        # Prix INCONNU : on ne sait pas ce que le client a, on ne DECIDE pas qu'il n'a plus rien.
        #
        # `plan_for_price_id` ne reconnait que les trois identifiants declares en variables
        # d'environnement. Tout le reste rendait `free`, c'est-a-dire retirait ses droits a un
        # client payant — sur un tarif migre, un identifiant renomme, ou une variable absente au
        # passage en live. Aucun de ces cas n'est une intention du client, et le webhook repond
        # 200 : la degradation ne se voyait nulle part. Meme classe que les `MAIL_*` et
        # `ANTHROPIC_API_KEY` non declares, ou l'absence d'une variable ETEINT une fonctionnalite
        # au lieu d'echouer.
        #
        # On garde donc ce que l'abonnement portait deja, et on le DIT. Cela ne peut pas accorder
        # de droits indus : le STATUT reste maitre, et `effective_plan_key` rend `free` des que
        # l'abonnement n'est plus actif — un abonnement resilie perd ses droits meme ici.
        plan_key = ""

    status = str(stripe_subscription.get("status") or "").strip().lower() or "unknown"
    lu = lire_abonnement(stripe_subscription)
    cancel_at_period_end = lu["resilie"]

    def _ts_to_dt(ts: Any) -> datetime | None:
        try:
            if ts is None:
                return None
            v = int(ts)
            if v <= 0:
                return None
            return datetime.fromtimestamp(v, tz=UTC)
        except Exception:
            return None

    cps = lu["debut"]
    cpe = lu["fin"]
    trial_end = _ts_to_dt(stripe_subscription.get("trial_end"))

    # Le plan AVANT l'ecriture, pour pouvoir dire ce que cet evenement a change. Sans cette
    # mesure, un webhook qui arrive et ne change rien est indiscernable d'un webhook qui n'est
    # jamais arrive — or c'est exactement la question que pose le rendez-vous du 27/09/2026,
    # ou un downgrade Business -> Pro doit se produire sur l'abonnement de test.
    _plan_avant = effective_plan_key(db, user_id=uid)

    existing = db.scalar(select(BillingSubscription).where(BillingSubscription.stripe_subscription_id == sid))
    if existing:
        existing.user_id = uid
        existing.stripe_customer_id = cid
        existing.stripe_price_id = price_id or existing.stripe_price_id
        if not plan_key:
            logger.error(
                "[STRIPE] prix inconnu %r sur l'abonnement %s : plan %r CONSERVE. "
                "Verifie STRIPE_PRICE_ID_SOLO/PRO/BUSINESS — un tarif migre ou une variable "
                "absente laisserait les clients sur un plan perime.",
                price_id, sid, existing.plan_key)
        existing.plan_key = plan_key or existing.plan_key or "free"
        existing.status = status
        existing.cancel_at_period_end = cancel_at_period_end
        existing.current_period_start = cps
        existing.current_period_end = cpe
        existing.trial_end = trial_end
        existing.stripe_data = _json_safe(stripe_subscription)
        db.add(existing)
        db.commit()
        _tracer_le_plan(db, user_id=uid, sid=sid, avant=_plan_avant)
        return existing

    row = BillingSubscription(
        user_id=uid,
        stripe_customer_id=cid,
        stripe_subscription_id=sid,
        stripe_price_id=price_id or "unknown",
        # Abonnement JAMAIS vu : il n'y a rien a conserver, et accorder un plan au hasard
        # donnerait des droits que personne n'a payes. `free` est ici le choix prudent, pas un
        # repli par defaut.
        plan_key=plan_key or "free",
        status=status,
        cancel_at_period_end=cancel_at_period_end,
        current_period_start=cps,
        current_period_end=cpe,
        trial_end=trial_end,
        stripe_data=_json_safe(stripe_subscription),
    )
    db.add(row)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        existing2 = db.scalar(select(BillingSubscription).where(BillingSubscription.stripe_subscription_id == sid))
        return existing2
    return row


def create_checkout_session_url(db: Session, *, user_id: str, email: str, plan_key: str) -> str:
    stripe_init()
    if not stripe_enabled():
        raise RuntimeError("stripe_not_configured")

    pk = (plan_key or "").strip().lower()
    price_id = price_id_for_plan(pk)
    if not price_id:
        raise RuntimeError("stripe_price_missing")

    base = public_base_url()
    if not base:
        raise RuntimeError("PUBLIC_BASE_URL missing")

    uid = (user_id or "").strip()
    if not uid:
        raise RuntimeError("missing_user_id")

    customer_id = client_stripe_valide(db, user_id=uid, email=email)
    upsert_customer_mapping(db, user_id=uid, stripe_customer_id=customer_id)
    # Un client cree avant LANGUE_CLIENT recevrait ses factures en anglais.
    _client_en_francais(customer_id)

    fiscal: dict[str, Any] = {}
    if automatic_tax_enabled():
        # Stripe calcule la TVA et la DETAILLE sur la facture ; un professionnel d'un autre pays
        # de l'UE saisit son numero de TVA et passe en autoliquidation. Le client existe deja :
        # sans `customer_update`, Stripe refuse d'y enregistrer l'adresse et le numero saisis.
        fiscal = {
            "automatic_tax": {"enabled": True},
            "tax_id_collection": {"enabled": True},
            "billing_address_collection": "required",
            "customer_update": {"address": "auto", "name": "auto"},
        }
    session = stripe.checkout.Session.create(  # type: ignore[attr-defined]
        mode="subscription",
        customer=customer_id,
        line_items=[{"price": price_id, "quantity": 1}],
        allow_promotion_codes=True,
        success_url=f"{base}/billing?success=1&session_id={{CHECKOUT_SESSION_ID}}",
        cancel_url=f"{base}/billing?canceled=1",
        client_reference_id=uid,
        metadata={"user_id": uid, "plan_key": pk},
        subscription_data={"metadata": {"user_id": uid, "plan_key": pk}},
        locale=i18n.current_lang(),
        **fiscal,
    )
    url = str(getattr(session, "url", "") or "").strip()
    if not url:
        raise RuntimeError("stripe_checkout_url_missing")
    return url


def create_billing_portal_url(db: Session, *, user_id: str, email: str, resilier: bool = False) -> str:
    """Le portail Stripe du client. `resilier` l'ouvre directement sur l'ecran de resiliation :
    la loi (« resiliation en trois clics », art. L215-1-1 du Code de la consommation) veut une
    fonction nommee sans ambiguite, et « Gerer l'abonnement » ne l'est pas."""
    stripe_init()
    if not stripe_enabled():
        raise RuntimeError("stripe_not_configured")

    base = public_base_url()
    if not base:
        raise RuntimeError("PUBLIC_BASE_URL missing")

    uid = (user_id or "").strip()
    if not uid:
        raise RuntimeError("missing_user_id")

    customer_id = client_stripe_valide(db, user_id=uid, email=email)

    sub_row = subscription_for_user(db, user_id=uid) if resilier else None
    sid = str(getattr(sub_row, "stripe_subscription_id", "") or "").strip()
    session = None
    if sid:
        confirmation = quote("Résiliation enregistrée. Vous en recevez la confirmation par e-mail.")
        try:
            session = stripe.billing_portal.Session.create(  # type: ignore[attr-defined]
                customer=customer_id,
                return_url=f"{base}/billing",
                locale=i18n.current_lang(),
                flow_data={
                    "type": "subscription_cancel",
                    "subscription_cancel": {"subscription": sid},
                    "after_completion": {"type": "redirect",
                                         "redirect": {"return_url": f"{base}/billing?msg={confirmation}"}},
                },
            )
        except Exception as e:
            # Le portail refuse le parcours si la resiliation n'y est pas autorisee (reglage du
            # tableau de bord). Le client doit pouvoir resilier quand meme : on ouvre le portail
            # entier, ou le bouton existe des qu'il est autorise, et on le DIT dans le journal.
            logger.warning("[STRIPE] parcours de resiliation refuse (%s: %s) : portail complet ouvert. "
                           "Autorise la resiliation dans la configuration du portail client.",
                           type(e).__name__, e)
    if session is None:
        session = stripe.billing_portal.Session.create(  # type: ignore[attr-defined]
            customer=customer_id,
            return_url=f"{base}/billing",
            locale=i18n.current_lang(),
        )
    url = str(getattr(session, "url", "") or "").strip()
    if not url:
        raise RuntimeError("stripe_portal_url_missing")
    return url


def _stripe_schedule_id_for_subscription(stripe_subscription: dict[str, Any]) -> str:
    # Stripe currently uses `schedule` on subscriptions when a schedule is attached.
    # Keep a fallback for older/alternate payloads.
    return _stripe_obj_id(stripe_subscription.get("schedule") or stripe_subscription.get("subscription_schedule"))


def _release_schedule_if_any(stripe_subscription: dict[str, Any]) -> None:
    sid = _stripe_schedule_id_for_subscription(stripe_subscription)
    if not sid:
        return
    try:
        stripe.SubscriptionSchedule.release(sid)  # type: ignore[attr-defined]
    except Exception:
        # If release fails (already released/canceled), keep going.
        return


def cancel_scheduled_plan_change(db: Session, *, user_id: str) -> bool:
    """Release the schedule holding a booked plan change, so the customer simply keeps their plan.

    The escape used to be implicit: only re-upgrading released the schedule (via
    `_release_schedule_if_any`), which meant a customer who simply changed their mind had to
    perform an unrelated plan change or write to support.

    Unlike `_release_schedule_if_any`, a failure here is NOT swallowed — this one was asked for
    by a person who is waiting to be told whether it worked. Returns False when there was
    nothing to cancel; raises when Stripe refused.
    """
    sub = subscription_for_user(db, user_id=user_id)
    if not sub:
        return False
    data = getattr(sub, "stripe_data", None)
    schedule_id = _stripe_schedule_id_for_subscription(data) if isinstance(data, dict) else ""
    if not schedule_id:
        return False

    stripe_init()
    if not stripe_enabled():
        raise RuntimeError("stripe_not_configured")
    stripe.SubscriptionSchedule.release(schedule_id)  # type: ignore[attr-defined]

    # Re-read the subscription: `schedule` is now null there, and the banner is drawn from it.
    # Skipping this leaves the page announcing a change that no longer exists.
    sub_id = str(getattr(sub, "stripe_subscription_id", "") or "").strip()
    if sub_id:
        sync_subscription_from_stripe(db, stripe_subscription_id=sub_id)
    logger.info("[STRIPE] released scheduled plan change %s for user %s", schedule_id, user_id)
    return True


def pending_plan_change(db: Session, *, user_id: str) -> dict[str, Any] | None:
    """The plan change already scheduled for the end of the period, if any.

    Nothing records it locally — a downgrade lives in a Stripe `subscription_schedule`, and the
    stored subscription object only carries its id. So this reads the source of truth, but only
    when that id is present: an account with no scheduled change costs no API call, which is the
    ordinary case on every /billing render.

    Returns {plan_key, label, effective_at, known} or None. `known=False` means a change IS
    pending but Stripe could not be read: better a vague warning than a page that invites the
    customer to request the same downgrade twice.
    """
    sub = subscription_for_user(db, user_id=user_id)
    if not sub:
        return None
    data = getattr(sub, "stripe_data", None)
    schedule_id = _stripe_obj_id((data or {}).get("schedule")) if isinstance(data, dict) else ""
    if not schedule_id:
        return None

    current_price = str(getattr(sub, "stripe_price_id", "") or "").strip()
    try:
        sched = _stripe_to_dict(stripe.SubscriptionSchedule.retrieve(schedule_id))  # type: ignore[attr-defined]
    except Exception as e:
        logger.warning("[STRIPE] schedule %s unreadable: %s: %s", schedule_id, type(e).__name__, e)
        return {"plan_key": "", "label": "", "effective_at": None, "known": False}
    if not sched or str(sched.get("status") or "").strip().lower() not in {"active", "not_started"}:
        return None

    # ONLY A PHASE THAT STARTS AFTER THE CURRENT ONE IS A CHANGE TO COME. Seen live on 29/09/2026:
    # once the booked Business -> Pro change ran (27/09), Stripe kept the schedule `active` with
    # both phases — Business (past) then Pro (current). Skipping only the CURRENT PRICE left the
    # past Business phase, and the page announced « passera en Business le 27/08/2026 » — the
    # reverse of what had happened, dated a month back. Stripe says which phase is current;
    # the clock is the fallback when it does not.
    current_phase = sched.get("current_phase") if isinstance(sched.get("current_phase"), dict) else {}
    try:
        threshold = int(current_phase.get("start_date") or 0) or int(datetime.now(UTC).timestamp())
    except (TypeError, ValueError):
        threshold = int(datetime.now(UTC).timestamp())

    for phase in sched.get("phases") or []:
        if not isinstance(phase, dict):
            continue
        items = phase.get("items") if isinstance(phase.get("items"), list) else []
        price_id = _stripe_obj_id(items[0].get("price")) if items and isinstance(items[0], dict) else ""
        if not price_id or price_id == current_price:
            continue  # the phase the customer is living in right now
        # A phase WITHOUT a start date stays reported, date unknown: the choice made earlier here —
        # a vague warning beats a page that invites the same change to be booked twice.
        try:
            debut = int(phase.get("start_date") or 0)
        except (TypeError, ValueError):
            debut = 0
        if debut and debut <= threshold:
            continue  # a phase already begun (or over) is history, not a pending change
        plan_key = plan_for_price_id(price_id)
        if not plan_key:
            continue
        start = phase.get("start_date")
        try:
            effective_at = datetime.fromtimestamp(int(start), tz=UTC) if start else None
        except (TypeError, ValueError, OSError):
            effective_at = None
        return {
            "plan_key": plan_key,
            "label": str((plan_catalog().get(plan_key) or {}).get("label") or plan_key.title()),
            "effective_at": effective_at,
            "known": True,
        }
    return None


def _invoice_is_settled(invoice_id: str) -> tuple[bool, str]:
    """Did this invoice actually collect its money?

    Deliberately reads only `status` / `amount_remaining` / `paid`: `invoice.payment_intent` was
    removed from the API in 2025 and reading it would make this silently wrong on the next
    version bump — the exact failure that kept `_stripe_to_dict` broken for a whole SDK major.
    An unreadable invoice counts as NOT settled: refusing an upgrade that was paid is
    recoverable, granting one that was not is not.
    """
    inv_id = (invoice_id or "").strip()
    if not inv_id:
        # `always_invoice` on a zero-amount change creates nothing to pay.
        return True, "no_invoice"
    try:
        inv = _stripe_to_dict(stripe.Invoice.retrieve(inv_id))  # type: ignore[attr-defined]
    except Exception as e:
        logger.error("[STRIPE] invoice retrieve failed for %s: %s: %s", inv_id, type(e).__name__, e)
        return False, "unreadable"
    if not inv:
        logger.error("[STRIPE] invoice %s decoded to nothing", inv_id)
        return False, "unreadable"
    status = str(inv.get("status") or "").strip().lower()
    try:
        remaining = int(inv.get("amount_remaining") or 0)
    except (TypeError, ValueError):
        remaining = 0
    settled = status == "paid" or bool(inv.get("paid")) or (status != "void" and remaining <= 0)
    logger.info("[STRIPE] upgrade invoice %s status=%s remaining=%s settled=%s", inv_id, status, remaining, settled)
    return settled, status


def _void_invoice_quietly(invoice_id: str) -> None:
    """Drop a failed upgrade invoice so it does not sit in dunning for a plan the customer
    never got. Best effort: the rollback matters, this is tidying."""
    inv_id = (invoice_id or "").strip()
    if not inv_id:
        return
    try:
        stripe.Invoice.void_invoice(inv_id)  # type: ignore[attr-defined]
    except Exception as e:
        logger.warning("[STRIPE] could not void failed upgrade invoice %s: %s: %s", inv_id, type(e).__name__, e)


def change_plan_now(db: Session, *, user_id: str, target_plan_key: str) -> BillingSubscription | None:
    stripe_init()
    if not stripe_enabled():
        raise RuntimeError("stripe_not_configured")

    uid = (user_id or "").strip()
    pk = (target_plan_key or "").strip().lower()
    if pk not in {"solo", "pro", "business"}:
        raise RuntimeError("invalid_plan")

    price_id = price_id_for_plan(pk)
    if not price_id:
        raise RuntimeError("stripe_price_missing")

    sub_row = subscription_for_user(db, user_id=uid)
    if not sub_row or str(getattr(sub_row, "status", "") or "").strip().lower() not in ACTIVE_SUB_STATUSES:
        raise RuntimeError("no_active_subscription")
    sub_id = str(getattr(sub_row, "stripe_subscription_id", "") or "").strip()
    if not sub_id:
        raise RuntimeError("missing_subscription_id")

    stripe_sub = _stripe_to_dict(stripe.Subscription.retrieve(sub_id))  # type: ignore[attr-defined]
    if not stripe_sub:
        raise RuntimeError("stripe_subscription_retrieve_failed")
    # La facture du prorata part tout de suite : elle doit partir en francais.
    if str(getattr(sub_row, "stripe_customer_id", "") or "").strip():
        _client_en_francais(str(sub_row.stripe_customer_id).strip())

    # If a schedule exists (previous downgrade), release it before doing an immediate change.
    _release_schedule_if_any(stripe_sub)

    item_id = _stripe_subscription_item_id(stripe_sub)
    if not item_id:
        raise RuntimeError("stripe_subscription_item_missing")

    # What to restore if the customer cannot pay the difference.
    previous_price_id = _stripe_subscription_price_id(stripe_sub)
    previous_plan_key = plan_for_price_id(previous_price_id) or str(
        (stripe_sub.get("metadata") or {}).get("plan_key") or ""
    ).strip().lower()

    # `always_invoice`, not `create_prorations`: bill the difference NOW instead of parking it on
    # the next invoice. Deferring meant granting the higher plan immediately against a payment
    # method last validated a month earlier, and leaving the customer with a plan change no
    # invoice explained — the owner himself could not tell why he was on Business.
    updated = stripe.Subscription.modify(  # type: ignore[attr-defined]
        sub_id,
        cancel_at_period_end=False,
        proration_behavior="always_invoice",
        items=[{"id": item_id, "price": price_id}],
        metadata={"user_id": uid, "plan_key": pk},
    )
    updated_dict = _stripe_to_dict(updated)
    if not updated_dict:
        return sync_subscription_from_stripe(db, stripe_subscription_id=sub_id)

    invoice_id = _stripe_obj_id(updated_dict.get("latest_invoice"))
    settled, invoice_status = _invoice_is_settled(invoice_id)
    if not settled:
        # An immediate charge can be refused, or need 3-D Secure it cannot obtain off-session.
        # Without this, the subscription would go past_due, `effective_plan_key` would read it as
        # `free`, and a customer would lose the plan they were ALREADY paying for merely for
        # trying to upgrade — strictly worse than deferring. Put them back where they were.
        logger.error(
            "[STRIPE] upgrade %s -> %s refused for user %s (invoice %s: %s); rolling back",
            previous_plan_key or "?", pk, uid, invoice_id or "-", invoice_status,
        )
        if previous_price_id:
            try:
                reverted = stripe.Subscription.modify(  # type: ignore[attr-defined]
                    sub_id,
                    proration_behavior="none",  # the rollback must not bill anything of its own
                    items=[{"id": item_id, "price": previous_price_id}],
                    metadata={"user_id": uid, "plan_key": previous_plan_key or pk},
                )
                reverted_dict = _stripe_to_dict(reverted)
                if reverted_dict:
                    upsert_subscription(db, stripe_subscription=reverted_dict)
                else:
                    sync_subscription_from_stripe(db, stripe_subscription_id=sub_id)
            except Exception as e:
                # Leave the DB describing Stripe's real state rather than a guess.
                logger.error("[STRIPE] rollback of failed upgrade %s failed: %s: %s", sub_id, type(e).__name__, e)
                sync_subscription_from_stripe(db, stripe_subscription_id=sub_id)
        _void_invoice_quietly(invoice_id)
        raise UpgradePaymentFailed(invoice_status)

    return upsert_subscription(db, stripe_subscription=updated_dict)


def schedule_plan_change_at_period_end(
    db: Session, *, user_id: str, target_plan_key: str
) -> tuple[BillingSubscription | None, datetime | None]:
    """
    Schedule a plan change at the end of the current billing period.
    Returns (subscription_row, effective_at_datetime).
    """
    stripe_init()
    if not stripe_enabled():
        raise RuntimeError("stripe_not_configured")

    uid = (user_id or "").strip()
    pk = (target_plan_key or "").strip().lower()
    if pk not in {"solo", "pro", "business"}:
        raise RuntimeError("invalid_plan")

    price_id = price_id_for_plan(pk)
    if not price_id:
        raise RuntimeError("stripe_price_missing")

    sub_row = subscription_for_user(db, user_id=uid)
    if not sub_row or str(getattr(sub_row, "status", "") or "").strip().lower() not in ACTIVE_SUB_STATUSES:
        raise RuntimeError("no_active_subscription")
    sub_id = str(getattr(sub_row, "stripe_subscription_id", "") or "").strip()
    if not sub_id:
        raise RuntimeError("missing_subscription_id")

    stripe_sub = _stripe_to_dict(stripe.Subscription.retrieve(sub_id))  # type: ignore[attr-defined]
    if not stripe_sub:
        raise RuntimeError("stripe_subscription_retrieve_failed")

    if lire_abonnement(stripe_sub)["resilie"]:
        raise RuntimeError("subscription_canceling")

    current_price_id = _stripe_subscription_price_id(stripe_sub)
    if not current_price_id:
        raise RuntimeError("stripe_subscription_price_missing")

    # Create or retrieve schedule.
    schedule_id = _stripe_schedule_id_for_subscription(stripe_sub)
    schedule: dict[str, Any] = {}
    if schedule_id:
        schedule = _stripe_to_dict(stripe.SubscriptionSchedule.retrieve(schedule_id))  # type: ignore[attr-defined]
    if not schedule:
        created = stripe.SubscriptionSchedule.create(from_subscription=sub_id)  # type: ignore[attr-defined]
        schedule = _stripe_to_dict(created)
        schedule_id = str(schedule.get("id") or "").strip()
    if not schedule_id:
        raise RuntimeError("stripe_schedule_create_failed")

    phases = schedule.get("phases") if isinstance(schedule.get("phases"), list) else []
    phase_current = schedule.get("current_phase") if isinstance(schedule.get("current_phase"), dict) else {}
    if not phase_current:
        now_ts = int(datetime.now(UTC).timestamp())
        for ph in phases:
            if not isinstance(ph, dict):
                continue
            try:
                s = int(ph.get("start_date") or 0)
            except Exception:
                continue
            if s <= 0:
                continue
            end_raw = ph.get("end_date")
            try:
                e = int(end_raw) if end_raw is not None else 0
            except Exception:
                e = 0
            if e and s <= now_ts < e:
                phase_current = ph
                break
            if not e and s <= now_ts:
                phase_current = ph
                break
        if not phase_current and phases and isinstance(phases[0], dict):
            phase_current = phases[0]

    start_date = int(phase_current.get("start_date") or stripe_sub.get("current_period_start") or 0)
    end_date_raw = phase_current.get("end_date") or stripe_sub.get("current_period_end") or 0
    try:
        end_date = int(end_date_raw)
    except Exception:
        end_date = 0
    if start_date <= 0 or end_date <= 0:
        raise RuntimeError("stripe_schedule_phase_dates_missing")

    effective_at = datetime.fromtimestamp(end_date, tz=UTC)

    # Des phases reecrites n'HERITENT pas du calcul de TVA de l'abonnement : on reporte le sien,
    # sans quoi le plan inferieur serait facture sans TVA des sa premiere echeance.
    taxe = stripe_sub.get("automatic_tax") if isinstance(stripe_sub.get("automatic_tax"), dict) else {}
    fiscal = {"automatic_tax": {"enabled": True}} if taxe.get("enabled") else {}
    stripe.SubscriptionSchedule.modify(  # type: ignore[attr-defined]
        schedule_id,
        end_behavior="release",
        phases=[
            {
                "start_date": start_date,
                "end_date": end_date,
                "items": [{"price": current_price_id, "quantity": 1}],
                **fiscal,
            },
            {
                "start_date": end_date,
                "items": [{"price": price_id, "quantity": 1}],
                **fiscal,
            },
        ],
    )

    # Sync so we persist the `schedule` id into stripe_data (useful for future upgrades).
    return sync_subscription_from_stripe(db, stripe_subscription_id=sub_id), effective_at


def sync_from_checkout_session(db: Session, *, session_id: str) -> BillingSubscription | None:
    stripe_init()
    if not stripe_enabled():
        return None
    sid = (session_id or "").strip()
    if not sid:
        return None
    sess = stripe.checkout.Session.retrieve(sid)  # type: ignore[attr-defined]
    sess = _stripe_to_dict(sess)
    sub_id = _stripe_obj_id(sess.get("subscription"))
    customer_id = _stripe_obj_id(sess.get("customer"))
    meta = sess.get("metadata") if isinstance(sess.get("metadata"), dict) else {}
    uid = str(meta.get("user_id") or "").strip() or str(sess.get("client_reference_id") or "").strip()
    if uid and customer_id:
        upsert_customer_mapping(db, user_id=uid, stripe_customer_id=customer_id)
    if not sub_id and customer_id:
        # Stripe attaches the subscription to the Checkout Session ASYNCHRONOUSLY, so on the
        # redirect back from payment `session.subscription` is frequently still null. The
        # webhook normally fills it in moments later — but if the webhook is not configured,
        # or its signing secret does not match, nothing ever does: the customer has paid,
        # sees "Free", and no error is recorded anywhere. Observed on a real test purchase,
        # which left a customer mapping and no subscription.
        # Asking Stripe directly makes the first purchase work on its own.
        sub_id = _latest_subscription_id_for_customer(customer_id)
    if not sub_id:
        return None
    return sync_subscription_from_stripe(db, stripe_subscription_id=sub_id)


def sync_subscription_from_customer(db: Session, *, user_id: str) -> BillingSubscription | None:
    """Reconcile straight from the Stripe customer already mapped to this user.

    The session-based path needs a `session_id`, which only exists on the redirect back from
    payment. Anyone who closed that tab, or whose reconciliation failed once, had no way back:
    they had paid, the customer mapping was in our database, and the page still said Free.
    Everything needed was already stored — nothing was asking Stripe.
    """
    stripe_init()
    if not stripe_enabled():
        return None
    cid = stripe_customer_id(db, user_id=user_id)
    if not cid:
        return None
    sub_id = _latest_subscription_id_for_customer(cid)
    if not sub_id:
        return None
    return sync_subscription_from_stripe(db, stripe_subscription_id=sub_id)


def _latest_subscription_id_for_customer(stripe_customer_id: str) -> str:
    """The subscription to trust for a customer: an active one, else the most recent.

    `status="all"` on purpose — a subscription can be `incomplete` for a few seconds after
    payment, and returning nothing in that window is what leaves a paying customer on Free.
    """
    cid = (stripe_customer_id or "").strip()
    if not cid:
        return ""
    try:
        listing = _stripe_to_dict(
            stripe.Subscription.list(customer=cid, status="all", limit=10)  # type: ignore[attr-defined]
        )
    except Exception:
        return ""
    rows = [r for r in (listing.get("data") or []) if isinstance(r, dict)]
    if not rows:
        return ""
    rows.sort(key=lambda r: int(r.get("created") or 0), reverse=True)
    for row in rows:
        if str(row.get("status") or "").strip().lower() in ACTIVE_SUB_STATUSES:
            return str(row.get("id") or "").strip()
    return str(rows[0].get("id") or "").strip()


def construct_webhook_event(*, payload: bytes, sig_header: str) -> dict[str, Any]:
    stripe_init()
    if not stripe_enabled():
        raise RuntimeError("stripe_not_configured")
    secret = _env("STRIPE_WEBHOOK_SECRET")
    if not secret:
        raise RuntimeError("stripe_webhook_secret_missing")
    event = stripe.Webhook.construct_event(payload, sig_header, secret)  # type: ignore[attr-defined]
    # Same conversion as everywhere else: a webhook that decodes to {} does nothing at all,
    # which is how renewals and cancellations would have been lost even once configured.
    return _stripe_to_dict(event)


def _est_resilie(sub: dict[str, Any]) -> bool:
    """Resilie a la demande du client : en fin de periode (`cancel_at_period_end`, ou `cancel_at`
    selon la version d'API), ou tout de suite (`canceled`). Un abonnement arrete par des echecs
    de paiement n'est PAS une resiliation : Stripe previent deja le client de l'impaye."""
    raison = sub.get("cancellation_details") if isinstance(sub.get("cancellation_details"), dict) else {}
    if str(raison.get("reason") or "") in {"payment_failed", "payment_disputed"}:
        return False
    statut = str(sub.get("status") or "").strip().lower()
    return bool(sub.get("cancel_at_period_end") or sub.get("cancel_at")) or statut == "canceled"


def _fin_de_l_abonnement(sub: dict[str, Any]) -> datetime | None:
    """La date ou l'abonnement s'arrete. Selon la version d'API, la fin de periode est portee par
    l'abonnement ou par son premier article."""
    articles = sub.get("items") if isinstance(sub.get("items"), dict) else {}
    lignes = articles.get("data") if isinstance(articles.get("data"), list) else []
    premier = lignes[0] if lignes and isinstance(lignes[0], dict) else {}
    for brut in (sub.get("ended_at"), sub.get("cancel_at"), sub.get("current_period_end"),
                 premier.get("current_period_end")):
        try:
            if brut and int(brut) > 0:
                return datetime.fromtimestamp(int(brut), tz=UTC)
        except Exception:
            continue
    return None


def handle_stripe_event(db: Session, *, event: dict[str, Any]) -> dict[str, Any] | None:
    """Traite l'evenement. Rend `{"resiliation": {...}}` la PREMIERE fois qu'un abonnement actif
    devient resilie, pour que l'appelant en envoie la confirmation — que la loi veut sur un
    support durable. Comparer avec la base, et non se fier au seul evenement, rend l'envoi
    unique : Stripe renvoie un evenement tant qu'il n'a pas eu de reponse."""
    etype = str(event.get("type") or "").strip()
    data = event.get("data") if isinstance(event.get("data"), dict) else {}
    obj = data.get("object") if isinstance(data.get("object"), dict) else {}
    if not etype:
        logger.warning("[STRIPE] evenement SANS TYPE ignore (charge utile inattendue)")
        return

    if etype == "checkout.session.completed":
        customer_id = _stripe_obj_id(obj.get("customer"))
        sub_id = _stripe_obj_id(obj.get("subscription"))
        meta = obj.get("metadata") if isinstance(obj.get("metadata"), dict) else {}
        uid = str(meta.get("user_id") or "").strip() or str(obj.get("client_reference_id") or "").strip()
        if uid and customer_id:
            upsert_customer_mapping(db, user_id=uid, stripe_customer_id=customer_id)
        if sub_id:
            sync_subscription_from_stripe(db, stripe_subscription_id=sub_id)
        return

    if etype.startswith("customer.subscription."):
        # object is already a subscription
        sid = str(obj.get("id") or "").strip()
        avant = db.scalar(select(BillingSubscription).where(BillingSubscription.stripe_subscription_id == sid)) if sid else None
        etait_actif = bool(avant) and str(getattr(avant, "status", "") or "").lower() in ACTIVE_SUB_STATUSES
        etait_resilie = bool(avant) and (bool(getattr(avant, "cancel_at_period_end", False))
                                         or _est_resilie(avant.stripe_data if isinstance(avant.stripe_data, dict) else {}))
        row = upsert_subscription(db, stripe_subscription=obj)
        if row is not None and etait_actif and not etait_resilie and _est_resilie(obj):
            return {"resiliation": {
                "user_id": str(row.user_id),
                "plan_key": str(row.plan_key or ""),
                "fin": _fin_de_l_abonnement(obj),
                "immediate": str(obj.get("status") or "").strip().lower() == "canceled",
            }}
        return None

    # DIRE QU'ON NE FAIT RIEN. Cette fonction ne traite que deux familles d'evenements et
    # sortait en silence pour toutes les autres ; la route, elle, journalise « traite » des
    # que le handler n'a pas leve. Un type ignore se lisait donc comme un succes.
    #
    # Le rendez-vous du 27/09/2026 en depend : un `subscription_schedule` fait basculer le
    # compte de test, et Stripe emet autour de lui des `subscription_schedule.*` et des
    # `invoice.*` que nous ignorons volontairement. Si le `customer.subscription.updated`
    # attendu n'arrivait pas — endpoint mal configure, evenement non selectionne — on ne
    # verrait que des lignes « traite » et on conclurait que tout va bien.
    logger.info("[STRIPE] evenement %s IGNORE : aucun traitement prevu pour ce type", etype)
    return None


def list_invoices(db: Session, *, user_id: str, limit: int = 12) -> list[dict[str, Any]]:
    """Return the last `limit` Stripe invoices for the given user (empty list if Stripe not configured)."""
    if not stripe_enabled():
        return []
    cid = stripe_customer_id(db, user_id=user_id)
    if not cid:
        return []
    stripe_init()
    try:
        raw = stripe.Invoice.list(customer=cid, limit=min(limit, 100))  # type: ignore[attr-defined]
        results: list[dict[str, Any]] = []
        for inv in (raw.get("data") if isinstance(raw, dict) else getattr(raw, "data", [])) or []:
            inv_dict = _stripe_to_dict(inv)
            amount_paid = inv_dict.get("amount_paid") or 0
            amount_due = inv_dict.get("amount_due") or 0
            currency = str(inv_dict.get("currency") or "eur").upper()
            created_ts = inv_dict.get("created")
            try:
                created_dt = datetime.fromtimestamp(int(created_ts), tz=UTC) if created_ts else None
            except Exception:
                created_dt = None
            results.append(
                {
                    "id": inv_dict.get("id", ""),
                    "number": inv_dict.get("number") or inv_dict.get("id", ""),
                    "status": str(inv_dict.get("status") or "unknown"),
                    "amount": amount_paid if inv_dict.get("status") == "paid" else amount_due,
                    "currency": currency,
                    "created_at": created_dt,
                    "hosted_url": inv_dict.get("hosted_invoice_url") or "",
                    "pdf_url": inv_dict.get("invoice_pdf") or "",
                }
            )
        return results
    except Exception:
        return []
