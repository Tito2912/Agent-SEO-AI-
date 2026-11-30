"""Three explained actions from existing crawl/GSC evidence; no network or writes.

The ordering is a product rule, not a prediction of traffic or revenue. Search Console
rows are measurements; low CTR does not diagnose its cause. Competitor topics are
untrusted observations and never sufficient on their own to commission a page.
"""
from __future__ import annotations

import hashlib
import math
import re
import unicodedata
from collections import defaultdict
from collections.abc import Iterable, Mapping
from typing import Any
from urllib.parse import quote, unquote, urljoin, urlsplit, urlunsplit

try:
    from . import competitors, keywords
except ImportError:
    import competitors
    import keywords


INDEXABILITY = frozenset({
    "http_404", "http_4xx", "http_500", "http_5xx", "blocked_by_robots",
    "noindex_page", "noindex_follow_page", "sitemap_noindex_page",
    "sitemap_4xx_page", "sitemap_5xx_page",
})
METADATA = frozenset({"missing_title", "empty_title", "missing_meta_description"})
INACTIVE_DECISIONS = frozenset({"refused", "dismissed", "ignored", "done", "completed", "in_progress", "accepted"})
_UTILITY = re.compile(r"(?:privacy|confidentialit|mentions|legal|cgu|cgv|cookie|connexion|login)", re.I)
_INTENT_WORDS = {
    "information": frozenset("comment pourquoi choisir guide tutoriel how why tutorial".split()),
    "comparison": frozenset("comparatif comparaison comparer avis prix tarif tarifs comparison compare review reviews pricing versus vs".split()),
    "action": frozenset("achat acheter commander devis reserver reservation buy order book booking quote".split()),
}
_INTENT_MARKERS = frozenset().union(*_INTENT_WORDS.values())
_WORD = re.compile(r"[^\W_]+", re.UNICODE)


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) and parsed >= 0 else None


def project_url(value: Any, base_url: str) -> str:
    """Return a same-origin page within the project's base path, or an empty string.

    Fragments identify the same page; queries and meaningful trailing slashes remain.
    Relative crawl URLs are accepted, protocol-relative or credentialed URLs are not.
    """
    if not isinstance(value, str) or not isinstance(base_url, str):
        return ""
    value = value.strip()
    if not value or value.startswith("//") or any(c.isspace() or ord(c) < 32 or c == "\\" for c in unquote(value)):
        return ""
    try:
        base = urlsplit(base_url)
        target = urlsplit(urljoin(base_url.rstrip("/") + "/", value))
        if any(p.scheme not in {"https", "http"} or not p.hostname or p.username or p.password for p in (base, target)):
            return ""
        def origin(parts):
            return parts.scheme, parts.hostname.lower(), parts.port or (443 if parts.scheme == "https" else 80)
        if origin(base) != origin(target):
            return ""
        decoded = unquote(target.path)
        if any(segment in {".", ".."} for segment in decoded.split("/")):
            return ""
        prefix = base.path.rstrip("/")
        if prefix and not (target.path == prefix or target.path.startswith(prefix + "/")):
            return ""
        return urlunsplit((target.scheme, target.netloc.lower(), target.path or "/", target.query, ""))
    except (ValueError, UnicodeError):
        return ""


def _identity(kind: str, target: str) -> str:
    return hashlib.sha256((kind + "\n" + target).encode("utf-8")).hexdigest()[:32]


def _rows(values: Any) -> list[dict]:
    if not isinstance(values, Iterable) or isinstance(values, (str, bytes, Mapping)):
        return []
    return [dict(row) for row in values if isinstance(row, Mapping)]


def _text_values(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value] if value.strip() else []
    return [v for v in value if isinstance(v, str) and v.strip()] if isinstance(value, (list, tuple)) else []


def _suppressed(decisions: Any) -> set[str]:
    if isinstance(decisions, Mapping):
        decisions = [{"action_key": key, "status": value} for key, value in decisions.items()]
    return {str(row.get("action_key")) for row in _rows(decisions)
            if isinstance(row.get("status", row.get("state")), str)
            and row.get("status", row.get("state")) in INACTIVE_DECISIONS}


def _fold(text: str) -> str:
    normalized = unicodedata.normalize("NFKD", text.casefold())
    return "".join(char for char in normalized if not unicodedata.combining(char))


def _subject(text: str, terms: set[str] | None = None) -> tuple[str, set[str]]:
    words = set(_WORD.findall(_fold(text)))
    intents = [intent for intent, markers in _INTENT_WORDS.items() if words & markers]
    if terms is None:
        terms = competitors.page_terms({"title": text})
    return (intents[0] if len(intents) == 1 else "",
            {_fold(term) for term in terms} - _INTENT_MARKERS)


def _same_subject(left: set[str], right: set[str]) -> bool:
    shared = len(left & right)
    # A more specific variant can add a term. Two searches that each add a
    # different qualifier may describe different subjects.
    return (bool(shared) and left == right) or (
        shared >= 2 and shared == min(len(left), len(right)) and 3 * shared >= 2 * max(len(left), len(right))
    )


def _known_coverage(candidate: dict, existing: list[tuple[str, str, set[str]]], *, from_crawl: bool = False) -> bool:
    topic_words = candidate["words"]
    return any(
        (not language or not candidate["language"] or language == candidate["language"])
        and (not intent or not candidate["intent"] or intent == candidate["intent"])
        and (_same_subject(words, topic_words)
             or (from_crawl and len(words & topic_words) >= min(3, len(topic_words))
                 and competitors.overlap(words, topic_words) >= 0.5))
        for language, intent, words in existing
    )


def _related_queries(queries: list[tuple[str, float, str, set[str]]], query: str,
                     intent: str, words: set[str]) -> list[str]:
    matching = [(text, impressions) for text, impressions, other_intent, other_words in queries
                if intent == other_intent and _same_subject(words, other_words)]
    grouped = {_fold(query): query}
    for text, _ in sorted(matching, key=lambda row: (-row[1], _fold(row[0]), row[0])):
        grouped.setdefault(_fold(text), text)
        if len(grouped) == 5:
            break
    return list(grouped.values())


def _topic_groups(topics: list[dict]):
    groups: list[list[dict]] = []
    for topic in sorted(topics, key=lambda t: (-len(t["business_terms"]), t["key"], t["title"], t["url"])):
        for group in groups:
            first = group[0]
            if (topic["intent"] == first["intent"] and topic["language"] == first["language"]
                    and _same_subject(topic["words"], first["words"])):
                group.append(topic)
                break
        else:
            groups.append([topic])
    return groups


def _ranked_actions(candidates: list, limit: int) -> list[dict[str, Any]]:
    selected, destinations = [], set()
    for _, action in sorted(candidates, key=lambda item: item[0]):
        destination = action["page_url"] or action["action_key"]
        if destination in destinations:
            continue
        destinations.add(destination)
        selected.append(action)
        if len(selected) == limit:
            break
    return selected


def recommend_actions(*, base_url: str, slug: str, report: Mapping | None = None,
                      query_rows: Iterable[dict] = (), competitor_topics: Iterable[dict] = (),
                      existing_pages: Iterable[dict] = (), business_context: Mapping | None = None,
                      decisions: Any = (), limit: int = 3) -> list[dict[str, Any]]:
    """Return at most three actionable proposals; never fill a quota with invented work.

    ``report`` is the existing dashboard report (pages, issues with count/examples).
    ``query_rows`` accepts normalized keyword/page rows or native keys=[query,page].
    ``competitor_topics`` is the output of competitors.compare, with covered/terms.
    ``business_context`` optionally supplies activity/services/topics, important_pages/priority_urls,
    expected_indexable_urls and excluded_topics. Only explicit business terms may
    justify a new subject; generic site vocabulary is not a business decision.
    """
    if not project_url(base_url, base_url):
        return []
    try:
        limit = max(0, min(3, int(limit)))
    except (TypeError, ValueError, OverflowError):
        return []
    if not limit:
        return []
    context = dict(business_context) if isinstance(business_context, Mapping) else {}
    report = dict(report) if isinstance(report, Mapping) else {}
    pages = _rows(existing_pages) + _rows(report.get("pages"))
    pages = [p for p in pages if project_url(p.get("url"), base_url)]
    own_urls = {project_url(p["url"], base_url) for p in pages}
    gsc = []
    queries_by_page: dict[str, list[tuple[str, float, str, set[str]]]] = defaultdict(list)
    for row in _rows(query_rows):
        keys = row.get("keys") if isinstance(row.get("keys"), list) else []
        url = project_url(row.get("page") or (keys[1] if len(keys) > 1 else ""), base_url)
        impressions, clicks, position = (_number(row.get(key)) for key in ("impressions", "clicks", "position"))
        if (not url or any(v is None for v in (impressions, clicks, position)) or not position
                or clicks > impressions or impressions != int(impressions) or clicks != int(clicks)):
            continue
        row.update(page=url, impressions=impressions, clicks=clicks, position=position,
                   ctr=clicks / impressions if impressions else 0)
        query = keywords.query_of(row)
        if query and impressions > 0:
            intent, words = _subject(query)
            queries_by_page[url].append((query, impressions, intent, words))
        gsc.append(row)
        own_urls.add(url)
    observed_impressions = {}
    for row in gsc:
        # Query/page rows can overlap. Max is enough to establish a measured signal
        # without advertising their sum as an exhaustive page total.
        observed_impressions[row["page"]] = max(observed_impressions.get(row["page"], 0), row["impressions"])
    priority = {project_url(u, base_url) for u in
                _text_values(context.get("priority_urls")) + _text_values(context.get("important_pages"))}
    expected = {project_url(u, base_url) for u in _text_values(context.get("expected_indexable_urls"))}
    declared_priority = priority | expected
    priority |= expected | {project_url(base_url, base_url)}
    priority.discard("")
    suppressed = _suppressed(decisions)
    root = "/projects/" + quote(str(slug), safe="")
    candidates = []

    def add(kind, target, title, reason, evidence, effort, uncertainty, href, ordering):
        key = _identity(kind, target)
        if key not in suppressed:
            candidates.append((ordering, {
                "action_key": key, "kind": kind, "title": title, "page_url": target if kind != "new_content" else "",
                "reason": reason, "evidence": evidence, "effort": effort,
                "uncertainty": uncertainty, "next_href": href,
            }))

    issues = report.get("issues")
    for issue_key, block in issues.items() if isinstance(issues, Mapping) else []:
        if issue_key not in INDEXABILITY | METADATA or not isinstance(block, Mapping):
            continue
        count = _number(block.get("count"))
        if count is None or count <= 0:
            continue
        examples = block.get("examples")
        for raw in examples if isinstance(examples, list) else []:
            url = project_url(raw.get("url") if isinstance(raw, Mapping) else raw, base_url)
            if not url or url not in own_urls or _UTILITY.search(url):
                continue
            important = url in priority or observed_impressions.get(url, 0) >= keywords.MIN_IMPRESSIONS
            if issue_key in INDEXABILITY and not important:
                continue
            if issue_key in METADATA:
                add("technical_metadata", url, "Préparer les métadonnées manquantes",
                    "L’analyse signale un titre ou une description manquants sur cette page.",
                    {"source": "crawl", "issue_key": issue_key, "reported_count": count,
                     "page_url": url, "gsc_available": bool(gsc)},
                    "court", "Le crawl constate l’absence ; il ne prédit pas un gain de trafic.",
                    root + "/issues", (2, -observed_impressions.get(url, 0), url, str(issue_key)))
            else:
                add("technical_indexability", url, "Vérifier l’accès et l’indexabilité de cette page",
                    "Une page importante présente un signal d’accès ou d’indexabilité à examiner avant de développer son contenu.",
                    {"source": "crawl", "issue_key": issue_key, "reported_count": count,
                     "page_url": url, "priority_declared": url in declared_priority,
                     "importance_basis": "customer" if url in declared_priority else "homepage"
                     if url == project_url(base_url, base_url) else "search_console",
                     "gsc_impressions_observed": observed_impressions.get(url), "gsc_available": bool(gsc)},
                    "à évaluer", "Un noindex ou un blocage peut être intentionnel : confirmer le rôle de la page avant de le retirer.",
                    root + "/issues", (0, -observed_impressions.get(url, 0), url, str(issue_key)))

    opportunities = keywords.find_opportunities(gsc, limit=5000)
    selected_pages = set()
    for opportunity in sorted(opportunities, key=lambda item: (-item["impressions"], item["query"])):
        url = opportunity["page"]
        if url in selected_pages or _UTILITY.search(url):
            continue
        selected_pages.add(url)
        near = opportunity["kind"] == keywords.KIND_NEAR_PAGE_ONE
        search = opportunity["query"]
        intent, words = _subject(search)
        add("improve_existing", url, "Renforcer une page déjà visible" if near else "Examiner une page peu cliquée",
            "La page apparaît sur une recherche pertinente à examiner, avec une position moyenne entre 11 et 20." if near
            else "La page reçoit des impressions mais peu de clics sur cette recherche.",
            {"source": "search_console", "query": search, "page_url": url, "intent": intent,
             "related_queries": _related_queries(queries_by_page[url], search, intent, words),
             "clicks": opportunity["clicks"], "impressions": opportunity["impressions"],
             "ctr": opportunity["ctr"], "position": opportunity["position"],
             "signal": opportunity["kind"]},
            "moyen", "L’intention, la concurrence et la présentation des résultats sont à vérifier ; le signal ne prouve pas que le titre est en cause.",
            root + "/keywords/opportunities", (1, -opportunity["impressions"], url, opportunity["query"]))

    first_actions = _ranked_actions(candidates, limit)
    if len(first_actions) == limit:
        return first_actions

    business_terms = competitors.page_terms({"title": " ".join(_text_values(context.get("activity"))
                                           + _text_values(context.get("services")) + _text_values(context.get("topics")))})
    excluded_terms = competitors.page_terms({"title": " ".join(_text_values(context.get("excluded_topics")))})
    eligible_topics = []
    for topic in _rows(competitor_topics):
        if topic.get("covered") is not False or not business_terms:
            continue
        title = str(topic.get("competitor_title") or topic.get("title") or "").strip()
        terms = competitors.page_terms({"title": title})
        supplied = topic.get("terms")
        if isinstance(supplied, list):
            terms |= competitors.page_terms({"title": " ".join(v for v in supplied if isinstance(v, str))})
        matched = terms & business_terms
        if not title or len(matched) < 2 or terms & excluded_terms:
            continue
        url = project_url(topic.get("competitor_url"), topic.get("competitor_url"))
        intent, words = _subject(title, terms)
        language = competitors.page_language({"lang": topic.get("competitor_language"), "url": url})
        eligible_topics.append({"key": " ".join(sorted(terms)), "title": title, "url": url,
                                "intent": intent, "words": words, "language": language,
                                "business_terms": sorted(matched)})

    if not eligible_topics:
        return first_actions

    known_languages = {project_url(p["url"], base_url): competitors.page_language(p) for p in pages}
    crawled_topics, observed_searches = [], []
    for page in pages:
        headings = " ".join(_text_values(page.get("title")) + _text_values(page.get("h1")))
        if not page.get("error") and page.get("status_code") in (None, 200):
            crawled_topics.append((competitors.page_language(page), *_subject(headings, competitors.page_terms(page))))
    for url, queries in queries_by_page.items():
        if not _UTILITY.search(url):
            language = known_languages.get(url) or competitors.page_language({"url": url})
            observed_searches.extend((language, intent, words) for _, _, intent, words in queries)

    new_topics = set()
    for group in _topic_groups(eligible_topics):
        topic = group[0]
        if topic["key"] in new_topics:
            continue
        # A persisted decision may refer to any former representative of this subject.
        if any(_identity("new_content", t["key"]) in suppressed
               or _known_coverage(t, crawled_topics, from_crawl=True)
               or _known_coverage(t, observed_searches)
               for t in group):
            continue
        titles = list(dict.fromkeys(t["title"] for t in group))
        add("new_content", topic["key"], "Évaluer un nouveau contenu utile à votre activité",
            "Un sujet observé chez un concurrent correspond à votre activité déclarée et pourrait compléter les pages repérées dans les données du site.",
            {"source": "competitor_crawl", "topic": topic["title"], "related_topics": titles[:5],
             "intent": topic["intent"], "business_terms": topic["business_terms"], "competitor_url": topic["url"],
             "gsc_available": bool(gsc)},
            "important", "L’analyse est un échantillon : vérifier l’absence de page équivalente et la demande avant de rédiger. Aucun volume de recherche n’est déduit.",
            root + "/content", (3, -len(topic["business_terms"]), topic["key"], ""))
        new_topics.add(topic["key"])
        if len(first_actions) + len(new_topics) == limit:
            break

    return _ranked_actions(candidates, limit)
