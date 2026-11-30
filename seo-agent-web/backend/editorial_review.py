"""Passages to check in an article, with the links that its text already cites."""
from __future__ import annotations

import re
from collections import defaultdict
from urllib.parse import unquote, urljoin, urlsplit

from bs4 import BeautifulSoup
from bs4.element import Comment, Doctype

_BLOCKS = ("p", "li", "td", "th", "dt", "dd", "blockquote", "figcaption",
           "h1", "h2", "h3", "h4", "h5", "h6")
_NON_PROSE = ("code", "pre", "script", "style", "noscript", "template")
_MAX_PASSAGES = 20
_MAX_EXCERPT = 420
_SIGNALS = (
    ("figure", re.compile(r"(?<!\w)\d+(?:[.,]\d+)?(?:\s*(?:%|h|ms|min|km|kg|go|gb))?(?!\w)", re.I)),
    ("price", re.compile(
        r"[€$£]\s*\d|\d\s*(?:[€$£]|(?:euros?|dollars?|pounds?|eur|usd|gbp)\b)"
        r"|\b(?:prix|tarifs?|gratuits?|gratuites?|gratuitement|prices?|pricing|free of charge|for free|free plan)\b",
        re.I,
    )),
    ("promise", re.compile(
        r"\b(?:garanti(?:e|s|es|t|r)?|guarantee(?:s|d)?|zéro risque|sans risque|à coup sûr"
        r"|à tous les coups|risk[- ]free|no risk|will always|will never)\b",
        re.I,
    )),
)


def _public_link(raw: str, site_url: str) -> str:
    if not raw or raw.startswith(("#", "//")) or any(c.isspace() for c in raw):
        return ""
    try:
        target = urljoin(site_url.rstrip("/") + "/", raw) if site_url else raw
        url = urlsplit(target)
        _ = url.port
        if (url.scheme not in {"http", "https"} or not url.hostname or url.username is not None
                or url.password is not None or any(ord(c) < 32 or c == "\\" for c in unquote(target))):
            return ""
        return target
    except ValueError:
        return ""


def _excerpt(text: str, position: int) -> str:
    if len(text) <= _MAX_EXCERPT:
        return text
    start = min(max(0, position - 120), len(text) - _MAX_EXCERPT)
    end = start + _MAX_EXCERPT
    return ("…" if start else "") + text[start:end] + ("…" if end < len(text) else "")


def passages_to_review(html: str, *, site_url: str, title: str = "") -> dict:
    """Keep links scoped to their passage and flag wording for a human review."""
    soup = BeautifulSoup(html, "html.parser")
    text_by_block: dict[int | None, list[str]] = defaultdict(list)
    links_by_block: dict[int | None, dict[str, str]] = defaultdict(dict)

    for node in soup.find_all(string=True):
        if isinstance(node, (Comment, Doctype)) or node.find_parent(_NON_PROSE):
            continue
        parent = node.find_parent(_BLOCKS)
        block = id(parent) if parent is not None else None
        text_by_block[block].append(str(node))
    for link in soup.find_all("a", href=True):
        if link.find_parent(_NON_PROSE):
            continue
        target = _public_link(str(link["href"]).strip(), site_url)
        if target:
            parent = link.find_parent(_BLOCKS)
            block = id(parent) if parent is not None else None
            links_by_block[block].setdefault(target, link.get_text(" ", strip=True)[:160] or target)

    candidates = [(title, {})] if title else []
    candidates.extend((" ".join("".join(parts).split()), links_by_block[block])
                      for block, parts in text_by_block.items())
    excerpts = []
    total = 0
    for text, links in candidates:
        signals = [(key, match.start()) for key, pattern in _SIGNALS if (match := pattern.search(text))]
        if not signals:
            continue
        total += 1
        if len(excerpts) < _MAX_PASSAGES:
            excerpts.append({"text": _excerpt(text, min(position for _, position in signals)),
                             "checks": [key for key, _ in signals],
                             "links": [{"url": url, "label": label} for url, label in links.items()]})
    return {"passages": excerpts, "remaining": total - len(excerpts)}
