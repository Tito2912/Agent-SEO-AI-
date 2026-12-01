# -*- coding: utf-8 -*-
"""La route et l'écran du mode « contenu seul » : mêmes portes que le mode GitHub, autre sortie.

Ce que ces tests défendent : aucun des deux modes n'est la porte dérobée de l'autre (plan,
quota compté en VERSIONS, cadence), un article sans crawl ne coûte rien, et un article ne se
relit que depuis son propre projet.
"""
from __future__ import annotations

import json
import re
import sys
import uuid
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import test_une_page_neuve_part_en_brouillon as _brouillon  # noqa: E402
from test_un_article_sans_depot import CRAWL, LIENS  # noqa: E402

# Les fixtures de compte et de plan de la suite brouillon, REEXPOSEES par affectation : un
# import direct suivi de leur usage en parametre est une redefinition pour ruff (F811), et la
# barriere CI la refuse.
app_module = _brouillon.app_module
Project = _brouillon.Project
customer = _brouillon.customer
plan = _brouillon.plan


@pytest.fixture()
def crawl(monkeypatch):
    etat = {"pages": list(CRAWL)}
    monkeypatch.setattr(app_module, "_own_pages_for_project",
                        lambda runs_dir, slug: (etat["pages"], "20260928-0600"))
    return etat


@pytest.fixture()
def modele(monkeypatch):
    vues: dict[str, str] = {}

    def _ai(*, system, user_msg, **kw):
        langue = re.search(r"LANGUE DE L'ARTICLE : (\S+)", user_msg).group(1)
        vues[langue] = user_msg
        return {"titre": "Titre %s" % langue, "description": "Desc %s" % langue,
                "slug": "levier-%s" % langue, "markdown": "## Partie\n\n%s\n" % LIENS[langue]}

    monkeypatch.setattr(app_module, "_correction_ai_json", _ai)
    return vues


def _post(client, slug, **body):
    client.get(f"/projects/{slug}")
    token = client.cookies.get(app_module._CSRF_COOKIE_NAME, "")
    return client.post(f"/api/projects/{slug}/content/article", json=body,
                       headers={app_module._CSRF_HEADER_NAME: token})


def test_la_fiche_metier_confirmee_alimente_uniquement_les_articles_du_projet(
        customer, plan, crawl, modele):
    client, slug, project_id, user_id = customer
    path = f"/projects/{slug}/content/business-facts"
    page = client.get(path + "?lang=en")
    assert page.status_code == 200 and page.headers["cache-control"] == "no-store"
    assert "Business information" in page.text and "Prices and terms" in page.text
    form = {"_csrf": client.cookies.get(app_module._CSRF_COOKIE_NAME), "revision": page.context["revision"],
            "offres": "Réparation des vélos à l’atelier.", "tarifs": "Forfait entretien à 49 € TTC."}

    unconfirmed = client.post(path, data=form, follow_redirects=False)
    assert unconfirmed.status_code == 422 and unconfirmed.context["values"]["tarifs"] == form["tarifs"]
    rejected = client.post(path, data={**form, "tarifs": "x" * 901, "confirmed": "true"}, follow_redirects=False)
    assert rejected.status_code == 422
    with app_module.DB.session() as db:
        assert "editorial_facts" not in db.get(Project, project_id).settings
    saved = client.post(path, data={**form, "confirmed": "true"}, follow_redirects=False)
    assert saved.status_code == 303 and not plan["debits"]
    recorded = client.get(saved.headers["location"])
    assert recorded.context["values"]["tarifs"] == form["tarifs"]
    assert client.post(path, data={**form, "confirmed": "true", "tarifs": "Ancienne saisie."},
                       follow_redirects=False).status_code == 409
    assert "Confirmed for this project" in client.get(f"/projects/{slug}/content?lang=en").text

    with app_module.DB.session() as db:
        settings = db.get(Project, project_id).settings
        fact_record = settings["editorial_facts"]
        assert fact_record["confirmed_by"] == user_id and fact_record["confirmed_at"]
        assert settings["github_repo"] == "client/site.fr"
        other_slug = f"other-{uuid.uuid4().hex[:8]}"
        db.add(Project(owner_user_id=user_id, slug=other_slug, site_name="Autre atelier",
                       base_url="https://autre.example/"))
        db.commit()

    assert _post(client, slug, sujet="Entretien du vélo", section="/fr/guides",
                 confirmed_facts={"tarifs": "Tarif injecté"}).status_code == 200
    assert form["tarifs"] in modele["fr"] and "Tarif injecté" not in modele["fr"]
    assert _post(client, other_slug, sujet="Entretien du vélo", section="/fr/guides").status_code == 200
    assert form["tarifs"] not in modele["fr"] and "aucune information métier confirmée" in modele["fr"]

    cleared = client.post(path, data={"_csrf": form["_csrf"], "revision": recorded.context["revision"]},
                          follow_redirects=False)
    assert cleared.status_code == 303
    assert client.get(path).context["values"] == {}
    with app_module.DB.session() as db:
        assert "editorial_facts" not in db.get(Project, project_id).settings


def test_sans_CRAWL_rien_n_est_redige_ni_debite(customer, plan, modele, monkeypatch) -> None:
    client, slug, _pid, _uid = customer
    monkeypatch.setattr(app_module, "_own_pages_for_project", lambda runs_dir, slug: ([], ""))
    r = _post(client, slug, sujet="Le levier", section="/fr/guides")
    assert r.status_code == 400 and "crawl" in r.json()["error"], r.text
    assert modele == {} and plan["debits"] == []


def test_un_article_en_trois_langues_rend_markdown_ET_html_et_debite_TROIS(
        customer, plan, crawl, modele) -> None:
    client, slug, _pid, _uid = customer
    r = _post(client, slug, sujet="Le levier", section="/fr/guides", langues=["de", ""])
    assert r.status_code == 200, r.text
    versions = r.json()["versions"]
    assert [v["code"] for v in versions] == ["fr", "de", "en"]
    fr = versions[0]
    assert fr["markdown"].startswith("# Titre fr\n") and fr["html"].startswith("<h1>Titre fr</h1>")
    assert fr["adresse"] == "/fr/guides/levier-fr/"
    assert [d.get("amount") for d in plan["debits"]] == [3], plan["debits"]


def test_les_ETAPES_d_un_article_se_suivent(customer, plan, crawl, modele) -> None:
    client, slug, _pid, _uid = customer
    _post(client, slug, sujet="Le levier", section="/fr/guides", langues=["de"],
          suivi="r-article-0001")
    etapes = client.get(f"/api/projects/{slug}/content/suivi/r-article-0001").json()["etapes"]
    assert etapes == ["Rédaction de la version principale", "Traduction en 1 langue, en parallèle",
                      "Vérification des liens internes"], etapes


def test_le_quota_est_compte_en_VERSIONS_avant_le_modele(customer, plan, crawl, modele) -> None:
    client, slug, _pid, _uid = customer
    plan["restant"] = 1
    r = _post(client, slug, sujet="Le levier", section="/fr/guides", langues=["de"])
    assert r.status_code == 402 and "Il te reste 1" in r.json()["error"], r.text
    assert modele == {}


def test_un_plan_sous_PRO_n_atteint_pas_le_modele(customer, plan, crawl, modele) -> None:
    client, slug, _pid, _uid = customer
    plan["plan"] = "solo"
    assert _post(client, slug, sujet="Le levier", section="/fr/guides").status_code == 402
    assert modele == {}


def test_l_article_se_RELIT_depuis_le_journal_sans_rien_couter(customer, plan, crawl, modele) -> None:
    client, slug, _pid, _uid = customer
    ecrit = _post(client, slug, sujet="Le levier", section="/fr/guides").json()
    modele.clear()
    debits = list(plan["debits"])
    lu = client.get(f"/api/projects/{slug}/content/article/{ecrit['id']}").json()
    assert lu["ok"] and lu["versions"] == ecrit["versions"] and lu["sujet"] == "Le levier"
    assert modele == {} and plan["debits"] == debits
    page = client.get(f"/projects/{slug}/content").text
    assert 'data-ouvrir-article="%s"' % ecrit["id"] in page


def test_l_apercu_et_la_relecture_du_journal_affichent_les_reperes_de_l_article(
        customer, plan, crawl, monkeypatch) -> None:
    client, slug, _pid, _uid = customer
    monkeypatch.setattr(app_module, "_correction_ai_json", lambda **kw: {
        "titre": "Le levier", "description": "Un exemple.", "slug": "levier",
        "markdown": "Le tarif est de 19 €. [Grille publique](https://preuves.example/tarifs).",
    })
    response = _post(client, slug, sujet="Le levier", section="/fr/guides")
    assert response.status_code == 200
    article = response.json()
    [version] = article["versions"]
    [passage] = version["editorial_review"]["passages"]
    assert passage["checks"] == ["figure", "price"]
    assert passage["links"] == [{"url": "https://preuves.example/tarifs", "label": "Grille publique"}]
    assert "Passages à relire" not in version["html"] and "Passages à relire" not in version["markdown"]
    reread = client.get(f"/api/projects/{slug}/content/article/{article['id']}")
    assert reread.json()["versions"] == article["versions"]
    with app_module.DB.session() as db:
        note = json.loads(db.get(app_module.IssueTask, article["id"]).note)
    assert "editorial_review" not in note["versions"][0]
    english = client.get(f"/projects/{slug}/content?lang=en")
    assert 'id="c-a-relecture"' in english.text
    assert "Passages to review before publishing" in english.text


def test_la_correction_du_brouillon_met_a_jour_la_langue_choisie_sans_rediger_de_nouveau(
        customer, plan, crawl, modele, monkeypatch):
    client, slug, _pid, _uid = customer
    response = _post(client, slug, sujet="Réparer un vélo", section="/fr/guides", langues=[""])
    assert response.status_code == 200, response.text
    created = response.json()
    task_id = created["id"]
    task_type = app_module.IssueTask
    with app_module.DB.session() as db:
        row = db.get(task_type, task_id)
        note = json.loads(row.note)
        english = next(v for v in note["versions"] if v["code"] == "en")
        english["contenu"] = english.pop("markdown")
        english.pop("h1", None)
        row.note = json.dumps(note, ensure_ascii=False)
        db.commit()

    def unexpected(*args, **kwargs):
        pytest.fail("A correction must neither generate nor charge for an article")

    monkeypatch.setattr(app_module, "_correction_ai_json", unexpected)
    monkeypatch.setattr(app_module, "_article_charge", unexpected)
    path = f"/projects/{slug}/content/article/{task_id}/edit/en"
    page = client.get(path + "?lang=en")
    assert page.status_code == 200 and page.headers["cache-control"] == "no-store"
    assert "Edit draft" in page.text and "Draft text (Markdown)" in page.text
    assert page.context["markdown"] == english["contenu"]
    payload = {"_csrf": client.cookies.get(app_module._CSRF_COOKIE_NAME), "revision": page.context["revision"],
               "title": "Workshop guide", "markdown": "The kit costs $19. [Price list](https://example.invalid/prices)."}
    assert client.post(path, data={**payload, "_csrf": ""}, follow_redirects=False).status_code == 403
    invalid = client.post(path, data={**payload, "markdown": "  "}, follow_redirects=False)
    assert invalid.status_code == 422 and invalid.context["title"] == payload["title"]
    saved = client.post(path, data=payload, follow_redirects=False)
    assert saved.status_code == 303
    assert saved.headers["location"] == f"/projects/{slug}/content?article={task_id}&version=en&brouillon=enregistre"
    # Retrying the same save is safe. A conflicting save keeps the user's unsaved text.
    assert client.post(path, data=payload, follow_redirects=False).status_code == 303
    conflict = client.post(path, data={**payload, "markdown": "Another change."}, follow_redirects=False)
    assert conflict.status_code == 409 and conflict.context["markdown"] == "Another change."

    loaded = client.get(f"/api/projects/{slug}/content/article/{task_id}")
    assert loaded.headers["cache-control"] == "no-store"
    with app_module.DB.session() as db:
        updated_note = json.loads(db.get(task_type, task_id).note)
        assert "contenu" not in updated_note["versions"][1]
    french, updated = loaded.json()["versions"]
    assert french == created["versions"][0]
    assert updated["titre"] == "Workshop guide" and "<h1>Workshop guide</h1>" in updated["html"]
    assert updated["description"] == created["versions"][1]["description"]
    assert updated["adresse"] == created["versions"][1]["adresse"]
    passage = updated["editorial_review"]["passages"][0]
    assert "price" in passage["checks"] and passage["links"][0]["url"] == "https://example.invalid/prices"


def test_le_brouillon_sans_code_de_langue_est_editable(customer, plan, crawl, modele):
    client, slug, _pid, _uid = customer
    created = _post(client, slug, sujet="Réparer un vélo", section="/fr/guides").json()
    task_id = created["id"]
    with app_module.DB.session() as db:
        row = db.get(app_module.IssueTask, task_id)
        note = json.loads(row.note)
        note["versions"][0].update(code="", langue="")
        row.note = json.dumps(note, ensure_ascii=False)
        db.commit()

    content = client.get(f"/projects/{slug}/content")
    assert 'courante.code || "_default"' in content.text
    assert "Version principale" in content.text
    path = f"/projects/{slug}/content/article/{task_id}/edit/_default"
    page = client.get(path)
    assert page.status_code == 200 and "Version principale" in page.text
    saved = client.post(path, data={"_csrf": client.cookies.get(app_module._CSRF_COOKIE_NAME),
        "revision": page.context["revision"], "title": "Le guide de l’atelier",
        "markdown": "Le kit coûte 19 €."}, follow_redirects=False)
    assert saved.status_code == 303 and "version=&brouillon=enregistre" in saved.headers["location"]
    [version] = client.get(f"/api/projects/{slug}/content/article/{task_id}").json()["versions"]
    assert version["code"] == "" and "Le kit coûte 19 €." in version["html"]


def test_l_article_d_un_AUTRE_projet_ne_se_lit_pas(customer, plan, crawl, modele) -> None:
    client, slug, _pid, uid = customer
    ecrit = _post(client, slug, sujet="Le levier", section="/fr/guides").json()
    autre = f"autre-{uuid.uuid4().hex[:8]}"
    with app_module.DB.session() as db:
        db.add(Project(owner_user_id=uid, slug=autre, site_name="autre", base_url="https://a.fr/",
                       settings={}))
        db.commit()
    r = client.get(f"/api/projects/{autre}/content/article/{ecrit['id']}")
    assert r.status_code == 404, r.text


def test_l_ecran_propose_les_SECTIONS_du_crawl_et_NOMME_la_langue_racine(
        customer, plan, crawl) -> None:
    """« /blog/mon-sujet » était proposé sur un site dont les pages vivent sous /guides ; et la
    langue de la racine s'affichait « racine (sans préfixe) » alors que ses pages la déclarent."""
    client, slug, _pid, _uid = customer
    page = client.get(f"/projects/{slug}/content").text
    # « 8 pages » ne disait pas ce qu'il comptait (capture du 28/09/2026).
    assert '<option value="/fr/guides">/fr/guides/ · 3 pages déjà publiées</option>' in page
    assert "EN (racine)" in page and 'data-iso="en"' in page


def test_la_section_RACINE_s_ecrit_une_seule_barre(customer, plan, crawl) -> None:
    """Vu sur make-avis le 02/11/2026 : « // · 15 pages déjà publiées »."""
    from test_un_article_sans_depot import _p
    client, slug, _pid, _uid = customer
    crawl["pages"] += [_p("/a-propos/", "en", "About"), _p("/contact/", "en", "Contact")]
    page = client.get(f"/projects/{slug}/content").text
    assert '<option value="/">/ · 2 pages déjà publiées</option>' in page
    assert "<option value=\"/\">//" not in page


def test_la_note_stockee_garde_le_MARKDOWN_pas_le_html(customer, plan, crawl, modele) -> None:
    """Le HTML est rendu a la lecture : une correction du rendu vaut pour les articles deja
    ecrits, sans migration."""
    client, slug, pid, _uid = customer
    ecrit = _post(client, slug, sujet="Le levier", section="/fr/guides").json()
    with app_module.DB.session() as db:
        note = json.loads(db.get(app_module.IssueTask, ecrit["id"]).note)
    assert "markdown" in note["versions"][0] and "html" not in note["versions"][0]


def test_le_sujet_proche_remonte_les_pages_indexables_du_meme_projet(customer, plan, monkeypatch):
    client, slug, project_id, _uid = customer
    with app_module.DB.session() as db:
        db.get(Project, project_id).base_url = "https://site.fr/atelier"
        db.commit()

    def page(path, **values):
        return {"url": f"https://site.fr{path}", "status_code": 200, "lang": "fr",
                "title": "Réparer un frein hydraulique", **values}

    primary = "/atelier/fr/frein-hydraulique"
    secondary = "/atelier/fr/regler-frein-hydraulique"
    pages = [
        page(secondary, title="Réparer puis régler un frein hydraulique"),
        page(primary, url="https://site.fr/ancien", final_url=f"https://site.fr{primary}"),
        page(primary + "/"),
        page("/autre/fr/par-ne-pas-afficher"),  # Same origin, different Wix site.
        page("/atelier/fr/no-index", meta_robots="noindex,follow"),
        page("/atelier/fr/non-indexable", indexable=False),
        page("/atelier/fr/introuvable", status_code=404),
        page("/atelier/fr/fiche.pdf", content_type="application/pdf"),
        page("/atelier/fr/guides"),
        page("/atelier"),
        page("/atelier/en/wrong-language", served_lang="en"),
        page("/atelier/fr/voiture", title="Entretien complet de la voiture"),
        page("/atelier/fr/redirect", final_url="https://ailleurs.example/fr/frein-hydraulique"),
    ]
    monkeypatch.setattr(app_module, "_own_pages_for_project", lambda *args: (pages, "20261201-080000"))

    def unexpected(*args, **kwargs):
        pytest.fail("The comparison must neither create nor charge for an article")

    monkeypatch.setattr(app_module, "_correction_ai_json", unexpected)
    monkeypatch.setattr(app_module, "_article_charge", unexpected)
    page_response = client.get(f"/projects/{slug}/content?lang=en")
    assert "Some pages already cover a related topic" in page_response.text
    path = f"/api/projects/{slug}/content/topic-overlap"
    headers = {app_module._CSRF_HEADER_NAME: client.cookies.get(app_module._CSRF_COOKIE_NAME)}
    body = {"sujet": "Reparer un frein hydraulique", "route": "/atelier/fr/nouvelle-page"}
    assert client.post(path, json=body).status_code == 403
    response = client.post(path, json=body, headers=headers)
    assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
    found = response.json()["pages"]
    assert [hit["url"] for hit in found] == [f"https://site.fr{primary}", f"https://site.fr{secondary}"]
    assert found[0]["shared_terms"] == ["frein", "hydraulique", "reparer"]
    assert client.post(path, json={**body, "sujet": "cadeau"}, headers=headers).json()["pages"] == []
    assert client.post(path.replace(slug, "autre-projet"), json=body, headers=headers).status_code == 404
    pages.clear()
    assert client.post(path, json=body, headers=headers).json() == {"ok": True, "pages": []}
