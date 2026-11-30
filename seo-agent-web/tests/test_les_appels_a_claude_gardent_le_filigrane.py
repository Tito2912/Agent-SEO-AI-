# -*- coding: utf-8 -*-
"""Aucun appel à Claude ne règle l'échantillonnage : le filigrane de ses textes en dépend.

Étude du 30/11/2026 (règlement (UE) 2024/1689, article 50, paragraphe 2). La page d'Anthropic
« How Claude marks AI-generated content » prévient que, sur certains modèles — dont ceux de
Noyaru, Sonnet 4.6 et Haiku 4.5 —, le filigrane texte n'est pas fiable dès que `temperature`,
`top_p` ou `top_k` quitte sa valeur par défaut. L'assistant envoyait `temperature: 0.3`.

Les deux seuls points d'appel à Claude sont vérifiés ici ; qu'il n'y en ait pas d'autre est tenu
par `test_la_consommation_ia_est_mesuree.py`.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

WEB_ROOT = Path(__file__).resolve().parents[1]
if str(WEB_ROOT) not in sys.path:
    sys.path.insert(0, str(WEB_ROOT))
os.environ.setdefault("SEO_AGENT_DISABLE_WORKER", "true")
os.environ.setdefault("SEO_AGENT_SECRET_KEY", "test-session-secret")
os.environ.setdefault("SEO_AGENT_ENCRYPTION_KEY", "test-encryption-secret")

from backend import app as m  # noqa: E402


class _Reponse:
    status_code = 200
    text = ""

    def json(self) -> dict:
        return {"content": [{"type": "text", "text": "ok"}], "usage": {}}


def _assistant() -> str:
    return m._assistant_claude_chat([{"role": "user", "content": "bonjour"}], system="s",
                                    model="claude-haiku-4-5-20251001")


def _redaction() -> str:
    return m._anthropic_messages_text(system="s", user_msg="u", model="claude-sonnet-4-6",
                                      max_tokens=100)


@pytest.mark.parametrize("appel", [_assistant, _redaction], ids=["assistant", "redaction"])
def test_aucun_reglage_d_echantillonnage_n_est_envoye_a_claude(appel, monkeypatch) -> None:
    envois: list[dict] = []

    def _post(url, **kw):
        envois.append(kw["json"])
        return _Reponse()

    monkeypatch.setenv("ANTHROPIC_API_KEY", "cle-test")
    monkeypatch.setattr(m.requests, "post", _post)

    assert appel() == "ok"
    assert len(envois) == 1
    assert not {"temperature", "top_p", "top_k"} & set(envois[0]), envois[0]
