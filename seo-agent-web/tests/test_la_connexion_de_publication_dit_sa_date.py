"""« Connexion vérifiée » dit QUAND, et un refus d'accès se voit (30/11/2026).

Constat de Codex le 28/11 : la démo WordPress avait été réinitialisée, son mot de passe
d'application ne valait plus ; la préparation refusait la connexion pendant que l'écran affichait
encore « Connexion vérifiée ». L'accès n'est contrôlé qu'à la connexion et à chaque opération :
l'écran donne la date du dernier contrôle réussi, garde un refus d'accès avec la marche à suivre,
et ne met pas la connexion en cause pour une panne passagère du CMS.
"""
import json
import re
from datetime import datetime, timezone

import pytest

from backend import app as m, cms_publication_routes as routes
from backend.models import IssueTask
import test_first_verified_correction as first

journey = first.journey


def csrf(data):
    page = data["client"].get(f'/projects/{data["slug"]}/agent')
    assert page.status_code == 200
    return re.search(r'name="_csrf"\s+value="([^"]+)"', page.text).group(1)


def post(data, suffix, **body):
    return data["client"].post(f'/projects/{data["slug"]}/{suffix}', data={"_csrf": csrf(data), **body},
                               follow_redirects=False)


def page(data):
    return data["client"].get(f'/projects/{data["slug"]}/content/publication?platform=wordpress').text


def meta(data):
    with m.DB.session() as db:
        project = db.get(m.Project, data["project_id"])
        row = m._user_connection_row(user_id=str(project.owner_user_id),
                                     key=routes.connection_key(project, "wordpress"), db=db)
        return dict(row.meta or {})


class FauxCms:
    """Le CMS, tel que le voit `check()` : il accepte, refuse l'accès ou ne répond pas."""
    reponse = {"verified": True, "label": "Atelier", "reason": "", "destinations": []}

    def __init__(self, *args, **kwargs):
        pass

    def check(self):
        return dict(FauxCms.reponse)


@pytest.fixture()
def connecte(journey, monkeypatch):
    monkeypatch.setattr(routes, "ContentTransport", FauxCms)
    monkeypatch.setattr(FauxCms, "reponse", {"verified": True, "label": "Atelier", "reason": "", "destinations": []})
    reponse = post(journey, "content/publication/connect", platform="wordpress", base_url=first.URL,
                   username="redaction", password="mot de passe d'application")
    assert reponse.status_code == 303 and "err=" not in reponse.headers["location"]
    with m.DB.session() as db:
        article = IssueTask(project_id=journey["project_id"], user_id=journey["owner"], issue_key=m._CONTENT_ARTICLE_KEY,
                            issue_label="Article rédigé", url="/guides/velo", status="done", severity="notice",
                            note=json.dumps({"versions": []}))
        db.add(article)
        db.commit()
        journey["article"] = str(article.id)
    return journey


def preparer(data):
    return post(data, "content/publication/prepare", platform="wordpress", version=data["article"] + "|fr")


def test_la_connexion_enregistree_dit_la_DATE_de_sa_verification(connecte) -> None:
    aujourd_hui = datetime.now(timezone.utc).strftime("%d/%m/%Y")
    assert meta(connecte)["verified_at"].startswith(datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    assert "Connexion vérifiée le " + aujourd_hui in page(connecte)


def test_un_ACCES_REFUSE_se_voit_sur_l_ecran_avec_la_marche_a_suivre(connecte, monkeypatch) -> None:
    monkeypatch.setattr(FauxCms, "reponse", {"verified": False, "label": "wordpress", "reason": "acces_refuse",
                                             "destinations": []})
    reponse = preparer(connecte)
    assert "err=" in reponse.headers["location"]
    message = connecte["client"].get(reponse.headers["location"]).text
    assert "Votre CMS refuse désormais cet accès" in message
    assert meta(connecte)["access_failed_reason"] == "acces_refuse"
    ecran = page(connecte)
    assert "votre CMS a refusé l’accès de cette connexion" in ecran
    assert "Connexion vérifiée" not in ecran, "l'écran ne dit plus « vérifiée » d'un accès refusé"


def test_une_PANNE_passagere_ne_met_pas_la_connexion_en_cause(connecte, monkeypatch) -> None:
    monkeypatch.setattr(FauxCms, "reponse", {"verified": False, "label": "wordpress", "reason": "injoignable",
                                             "destinations": []})
    reponse = preparer(connecte)
    message = connecte["client"].get(reponse.headers["location"]).text
    assert "Votre CMS n’a pas répondu. La connexion reste enregistrée" in message
    assert "access_failed_at" not in meta(connecte)
    assert "Connexion vérifiée le " in page(connecte)


def test_un_controle_REUSSI_efface_le_refus(connecte, monkeypatch) -> None:
    monkeypatch.setattr(FauxCms, "reponse", {"verified": False, "label": "wordpress", "reason": "acces_refuse",
                                             "destinations": []})
    preparer(connecte)
    assert "access_failed_at" in meta(connecte)
    monkeypatch.setattr(FauxCms, "reponse", {"verified": True, "label": "Atelier", "reason": "", "destinations": []})
    preparer(connecte)  # l'article sans version échoue plus loin ; le contrôle d'accès, lui, a réussi
    assert "access_failed_at" not in meta(connecte) and "access_failed_reason" not in meta(connecte)
    assert "votre CMS a refusé" not in page(connecte)


def test_une_connexion_d_AVANT_ne_s_invente_pas_de_date(connecte) -> None:
    with m.DB.session() as db:
        project = db.get(m.Project, connecte["project_id"])
        row = m._user_connection_row(user_id=str(project.owner_user_id),
                                     key=routes.connection_key(project, "wordpress"), db=db)
        row.meta = {k: v for k, v in (row.meta or {}).items() if k != "verified_at"}
        db.commit()
    assert "Connexion vérifiée à son enregistrement" in page(connecte)


@pytest.mark.parametrize("raison", sorted(routes.CHECK_MESSAGES))
def test_chaque_message_de_controle_est_traduit(raison) -> None:
    from backend import i18n
    assert i18n.translate(routes.CHECK_MESSAGES[raison], "en") != routes.CHECK_MESSAGES[raison]
