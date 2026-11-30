# -*- coding: utf-8 -*-
"""« Télécharger toutes mes données » (05/11/2026, backend/export_compte.py).

La restitution promise par le DPA (article 15) et la portabilité du RGPD (article 20). Ce que ces
tests défendent : l'export rend TOUT ce que la base rattache au compte, y compris ce qui n'en
dépend qu'indirectement ; il ne rend AUCUN secret ; il ne rend RIEN d'un autre compte, même quand
le titulaire a travaillé sur le projet de quelqu'un d'autre ; les fichiers d'analyse partent les
plus récents d'abord, jusqu'au plafond, le reste listé ; le titulaire seul le télécharge, au plus
trois fois par heure, et le fichier temporaire disparaît après l'envoi.
"""
from __future__ import annotations

import datetime as dt
import io
import json
import os
import sys
import tempfile
import threading
import time
import uuid
import zipfile
from pathlib import Path

import pytest

WEB_ROOT = Path(__file__).resolve().parents[1]
if str(WEB_ROOT) not in sys.path:
    sys.path.insert(0, str(WEB_ROOT))
TEST_ROOT = Path(tempfile.mkdtemp(prefix="seo-agent-export-"))
os.environ.setdefault("SEO_AGENT_DATA_DIR", str(TEST_ROOT / "data"))
os.environ.setdefault("SEO_AGENT_RUNS_DIR", str(TEST_ROOT / "runs"))
os.environ.setdefault("SEO_AGENT_SECRET_KEY", "test-session-secret")
os.environ.setdefault("SEO_AGENT_ENCRYPTION_KEY", "test-encryption-secret")
os.environ.setdefault("SEO_AGENT_DISABLE_WORKER", "true")

from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import select  # noqa: E402

from backend import app as m  # noqa: E402
from backend import auth, export_compte  # noqa: E402
from backend.models import (AuditLog, PasswordResetToken, Project, TrackedKeyword,  # noqa: E402
                            TrackedKeywordSnapshot, User, UserConnection)


def _compte(db, prefixe: str) -> User:
    user = User(email="%s-%s@exemple.fr" % (prefixe, uuid.uuid4().hex[:8]), password_hash="pbkdf2$EMPREINTE-SECRETE")
    db.add(user)
    db.flush()
    return user


def _projet(db, user: User, slug: str, **reglages) -> Project:
    projet = Project(owner_user_id=user.id, slug=slug, base_url="https://%s.exemple.fr" % slug, site_name=slug,
                     settings=reglages)
    db.add(projet)
    db.flush()
    return projet


@pytest.fixture()
def comptes():
    """A (le titulaire) et B (un autre compte, sur le projet duquel A a travaillé)."""
    m.DB.create_tables()
    with m.DB.session() as db:
        a, b = _compte(db, "titulaire"), _compte(db, "autre")
        pa = _projet(db, a, "boutique-a", wordpress={"url": "https://boutique-a.exemple.fr", "app_password": "MDP-WP"},
                     jeton_chiffre="enc:CHIFFRE-SECRET")
        pb = _projet(db, b, "site-b")
        mot_a = TrackedKeyword(project_id=pa.id, user_id=a.id, query="chaussures de randonnée")
        mot_b = TrackedKeyword(project_id=pb.id, user_id=a.id, query="MOT-DU-COMPTE-B")
        db.add_all([mot_a, mot_b])
        db.flush()
        db.add(TrackedKeywordSnapshot(keyword_id=mot_a.id, captured_on=dt.date(2026, 11, 1), clicks=42))
        db.add(UserConnection(user_id=a.id, key="github", secret_value="JETON-GITHUB-SECRET",
                              meta={"login": "titulaire", "access_token": "JETON-DANS-META"}))
        db.add(AuditLog(actor_user_id=a.id, action="project.create", status="ok", meta={"slug": "boutique-a"}))
        db.add(PasswordResetToken(user_id=a.id, token_hash="EMPREINTE-DE-JETON-" + uuid.uuid4().hex[:12],
                                  expires_at=dt.datetime.now(dt.timezone.utc)))
        db.commit()
        return {"a": a.id, "b": b.id, "email_a": a.email, "email_b": b.email, "pa": pa.id, "pb": pb.id}


def _lignes(uid):
    with m.DB.session() as db:
        return export_compte.lignes_du_compte(db, uid)


SECRETS = ["EMPREINTE-SECRETE", "MDP-WP", "CHIFFRE-SECRET", "JETON-GITHUB-SECRET", "JETON-DANS-META", "EMPREINTE-DE-JETON"]


# ── Ce qui sort, ce qui ne sort pas ─────────────────────────────────────────────────────────

def test_TOUT_ce_qui_depend_du_compte_sort(comptes) -> None:
    lignes = _lignes(comptes["a"])
    assert [u["email"] for u in lignes["users"]] == [comptes["email_a"]]
    assert [p["id"] for p in lignes["projects"]] == [comptes["pa"]]
    assert [k["query"] for k in lignes["tracked_keywords"]] == ["chaussures de randonnée"]
    assert [s["clicks"] for s in lignes["tracked_keyword_snapshots"]] == [42], "dépendance indirecte"
    assert lignes["user_connections"][0]["key"] == "github" and lignes["user_connections"][0]["meta"]["login"] == "titulaire"
    assert any(e["action"] == "project.create" for e in lignes["audit_logs"])
    assert lignes["projects"][0]["settings"]["wordpress"]["url"] == "https://boutique-a.exemple.fr"


def test_AUCUN_secret_ne_sort(comptes) -> None:
    lignes = _lignes(comptes["a"])
    tout = json.dumps(lignes, ensure_ascii=False)
    assert not [s for s in SECRETS if s in tout]
    assert "password_hash" not in lignes["users"][0] and "secret_value" not in lignes["user_connections"][0]
    assert "password_reset_tokens" not in lignes
    reglages = lignes["projects"][0]["settings"]
    assert reglages["wordpress"]["app_password"] == export_compte.MASQUE and reglages["jeton_chiffre"] == export_compte.MASQUE


def test_RIEN_d_un_autre_compte_meme_par_une_colonne_cree_par(comptes) -> None:
    """A a suivi un mot-clé dans le projet de B : il appartient au projet de B, pas à l'export de A."""
    tout = json.dumps(_lignes(comptes["a"]), ensure_ascii=False)
    assert comptes["email_b"] not in tout and comptes["pb"] not in tout and "MOT-DU-COMPTE-B" not in tout


def test_le_nettoyage_des_valeurs() -> None:
    assert export_compte.nettoyer({"niveau": {"api_key": "x", "issue_key": "title_missing", "liste": ["enc:abc", 3]},
                                   "quand": dt.datetime(2026, 11, 5, 8, 0, tzinfo=dt.timezone.utc),
                                   "brut": b"\x00\x01"}) == {
        "niveau": {"api_key": export_compte.MASQUE, "issue_key": "title_missing", "liste": [export_compte.MASQUE, 3]},
        "quand": "2026-11-05T08:00:00+00:00", "brut": export_compte.MASQUE}


# ── Le ZIP ───────────────────────────────────────────────────────────────────────────────────

def _fichier(chemin: Path, octets: int, age_s: float) -> None:
    chemin.parent.mkdir(parents=True, exist_ok=True)
    chemin.write_bytes(b"x" * octets)
    instant = dt.datetime.now().timestamp() - age_s
    os.utime(chemin, (instant, instant))


def test_le_zip_ses_tables_ses_analyses_recentes_et_son_plafond(comptes, tmp_path) -> None:
    racine = tmp_path / "runs"
    _fichier(racine / comptes["a"] / "r1" / "report.json", 400, age_s=10)
    _fichier(racine / comptes["a"] / "r2" / "report.json", 400, age_s=1000)
    _fichier(racine / comptes["a"] / "r3" / "report.json", 400, age_s=5)
    destination = tmp_path / "export.zip"
    with m.DB.session() as db:
        user = db.get(User, comptes["a"])
        manifeste = export_compte.construire(
            db, user, destination, fichiers=export_compte.fichiers_locaux([racine / comptes["a"]], racine), plafond=900)
    with zipfile.ZipFile(destination) as archive:
        noms = set(archive.namelist())
        assert {"donnees/users.json", "donnees/users.csv", "manifeste.json", "LISEZMOI.txt"} <= noms
        assert json.loads(archive.read("donnees/users.json"))[0]["email"] == comptes["email_a"]
        assert "chaussures de randonnée" in archive.read("donnees/tracked_keywords.csv").decode("utf-8")
    plus_recents = {"analyses/%s/r3/report.json" % comptes["a"], "analyses/%s/r1/report.json" % comptes["a"]}
    assert plus_recents <= noms and manifeste["analyses"]["fichiers"] == 2
    assert manifeste["analyses"]["laisses_de_cote"] == ["analyses/%s/r2/report.json" % comptes["a"]]


def test_le_zip_en_anglais_porte_un_README(comptes, tmp_path) -> None:
    with m.DB.session() as db:
        export_compte.construire(db, db.get(User, comptes["a"]), tmp_path / "e.zip", fichiers=[], langue="en")
    with zipfile.ZipFile(tmp_path / "e.zip") as archive:
        assert "README.txt" in archive.namelist() and "LISEZMOI.txt" not in archive.namelist()


def _en_memoire(nom, contenu: bytes, date: float, ouvertures: list | None = None):
    def ouvrir():
        if ouvertures is not None:
            ouvertures.append(nom)
        return io.BytesIO(contenu)
    return export_compte.Fichier(nom, len(contenu), date, ouvrir)


def test_au_dela_du_DELAI_le_reste_est_laisse_de_cote_sans_etre_lu(comptes, tmp_path) -> None:
    """Le premier passage en production tournait sans fin : la préparation a désormais une limite."""
    instants = iter([0.0, 1.0, 100.0, 101.0])
    ouverts: list[str] = []
    fichiers = [_en_memoire("analyses/a.json", b"a", 3, ouverts), _en_memoire("analyses/b.json", b"b", 2, ouverts),
                _en_memoire("analyses/c.json", b"c", 1, ouverts)]
    with m.DB.session() as db:
        manifeste = export_compte.construire(db, db.get(User, comptes["a"]), tmp_path / "d.zip", fichiers=fichiers,
                                             delai_s=60, horloge=lambda: next(instants))
    assert ouverts == ["analyses/a.json"], "rien n'est lu après le délai"
    assert manifeste["analyses"]["delai_atteint"] is True
    assert manifeste["analyses"]["laisses_de_cote"] == ["analyses/b.json", "analyses/c.json"]


def test_un_fichier_ILLISIBLE_n_empeche_pas_l_export(comptes, tmp_path) -> None:
    def casse():
        raise ConnectionError("S3 injoignable")

    fichiers = [export_compte.Fichier("analyses/perdu.json", 10, 2, casse), _en_memoire("analyses/ok.json", b"ok", 1)]
    with m.DB.session() as db:
        manifeste = export_compte.construire(db, db.get(User, comptes["a"]), tmp_path / "i.zip", fichiers=fichiers)
    with zipfile.ZipFile(tmp_path / "i.zip") as archive:
        assert archive.read("analyses/ok.json") == b"ok" and "analyses/perdu.json" not in archive.namelist()
    assert manifeste["analyses"]["laisses_de_cote"] == ["analyses/perdu.json"]


def test_un_meme_nom_sur_le_disque_et_dans_S3_ne_part_qu_UNE_fois_le_plus_recent(comptes, tmp_path) -> None:
    ouverts: list[str] = []
    fichiers = [_en_memoire("analyses/r.json", b"ancien", 1, ouverts), _en_memoire("analyses/r.json", b"recent", 5, ouverts)]
    with m.DB.session() as db:
        export_compte.construire(db, db.get(User, comptes["a"]), tmp_path / "u.zip", fichiers=fichiers)
    with zipfile.ZipFile(tmp_path / "u.zip") as archive:
        assert archive.read("analyses/r.json") == b"recent"
    assert ouverts == ["analyses/r.json"]


# ── La route ─────────────────────────────────────────────────────────────────────────────────

def _client(uid) -> TestClient:
    client = TestClient(m.app)
    client.cookies.set(auth.SESSION_COOKIE_NAME, auth.make_session_token(user_id=uid, secret=os.environ["SEO_AGENT_SECRET_KEY"]))
    return client


def test_le_titulaire_telecharge_SON_export_et_le_fichier_temporaire_disparait(comptes, monkeypatch) -> None:
    crees: list[str] = []
    vrai = tempfile.mkstemp
    monkeypatch.setattr(m.tempfile, "mkstemp", lambda **kw: (lambda r: crees.append(r[1]) or r)(vrai(**kw)))
    with _client(comptes["a"]) as client:
        reponse = client.get("/settings/account/export.zip")
    assert reponse.status_code == 200 and reponse.headers["content-type"] == "application/zip"
    assert 'filename="noyaru-donnees-' in reponse.headers["content-disposition"]
    assert reponse.headers["cache-control"] == "no-store"
    with zipfile.ZipFile(io.BytesIO(reponse.content)) as archive:
        tout = "".join(archive.read(n).decode("utf-8", "replace") for n in archive.namelist())
    assert comptes["email_a"] in tout and comptes["email_b"] not in tout
    assert not [s for s in SECRETS if s in tout]
    assert crees and not any(os.path.exists(c) for c in crees), "le ZIP temporaire est effacé après l'envoi"
    with m.DB.session() as db:
        trace = db.scalars(select(AuditLog).where(AuditLog.action == "account.export",
                                                  AuditLog.actor_user_id == comptes["a"])).one()
    assert trace.status == "ok" and trace.meta["tables"] >= 5


def test_les_analyses_de_S3_partent_en_FLUX_sans_tout_ramener(comptes, monkeypatch) -> None:
    """Premier passage en production (05/11/2026) : l'export ramenait TOUTES les analyses du compte
    de S3 sur le disque avant de garder 300 Mo, et la requête tournait sans fin. Le worker n'a pas
    de disque : ses analyses vivent dans S3 ; seules celles qui entrent sont lues, en flux."""
    listes: list[Path] = []
    lus: list[str] = []

    def lister(racine, dossier):
        listes.append(Path(dossier))
        if Path(dossier).name != comptes["a"]:
            raise ConnectionError("S3 injoignable")  # une panne n'empêche pas l'export
        return [{"key": "runs/%s/r9/report.json" % comptes["a"], "relative": "%s/r9/report.json" % comptes["a"],
                 "size": 7, "modified": 2_000_000_000.0}]

    monkeypatch.setattr(m.object_store, "s3_enabled", lambda: True)
    monkeypatch.setattr(m.object_store, "list_runs_objects", lister)
    monkeypatch.setattr(m.object_store, "open_runs_object", lambda key: lus.append(key) or io.BytesIO(b"rapport"))
    monkeypatch.setattr(m.object_store, "restore_runs_tree",
                        lambda *a: pytest.fail("l'export ne ramène plus tout le dossier sur le disque"))
    with _client(comptes["a"]) as client:
        reponse = client.get("/settings/account/export.zip")
    assert reponse.status_code == 200
    with zipfile.ZipFile(io.BytesIO(reponse.content)) as archive:
        assert archive.read("analyses/%s/r9/report.json" % comptes["a"]) == b"rapport"
    assert lus == ["runs/%s/r9/report.json" % comptes["a"]]
    assert (m.DEFAULT_RUNS_DIR / comptes["a"]).resolve() in listes
    assert any(p.name == "boutique-a" for p in listes), "et les dossiers anciens, rangés par projet"


def test_la_liste_S3_ne_telecharge_RIEN_et_suit_les_pages(monkeypatch, tmp_path) -> None:
    from backend import object_store

    appels: list[dict] = []

    class FauxClient:
        def list_objects_v2(self, **kw):
            appels.append(kw)
            quand = dt.datetime(2026, 11, 5, tzinfo=dt.timezone.utc)
            if "ContinuationToken" not in kw:
                return {"Contents": [{"Key": "seo-runs/u1/r1/a.json", "Size": 10, "LastModified": quand}],
                        "IsTruncated": True, "NextContinuationToken": "suite"}
            return {"Contents": [{"Key": "seo-runs/u1/r2/b.json", "Size": 20, "LastModified": quand},
                                 {"Key": "ailleurs/x.json", "Size": 1, "LastModified": quand}], "IsTruncated": False}

        def download_file(self, *a, **k):
            pytest.fail("lister ne télécharge rien")

    monkeypatch.setenv("SEO_AGENT_RUNS_DIR", str(tmp_path))
    monkeypatch.setenv("S3_BUCKET_NAME", "bucket")
    monkeypatch.delenv("S3_PREFIX", raising=False)
    monkeypatch.setattr(object_store, "_s3_client", lambda: FauxClient())
    objets = object_store.list_runs_objects(tmp_path, tmp_path / "u1")
    assert [(o["relative"], o["size"]) for o in objets] == [("u1/r1/a.json", 10), ("u1/r2/b.json", 20)]
    assert appels[0]["Prefix"] == "seo-runs/u1/" and appels[1]["ContinuationToken"] == "suite"
    assert objets[0]["modified"] == dt.datetime(2026, 11, 5, tzinfo=dt.timezone.utc).timestamp()


def test_un_second_clic_pendant_la_preparation_ne_relance_RIEN_et_ne_compte_PAS(comptes, monkeypatch) -> None:
    """05/11/2026 : des clics en double, pendant une préparation, avaient épuisé la limite par heure."""
    en_cours = m._Export()
    en_cours.faits, en_cours.total = 120, 17534
    monkeypatch.setattr(m, "_EXPORTS", {comptes["a"]: en_cours})
    monkeypatch.setattr(m, "_preparer_export", lambda *a: pytest.fail("un export est déjà en préparation"))
    monkeypatch.setattr(m, "_rate_limit_retry_after", lambda **kw: pytest.fail("le second clic ne compte pas"))
    with _client(comptes["a"]) as client:
        reponse = client.get("/settings/account/export.zip", follow_redirects=False)
    assert reponse.status_code == 200 and reponse.headers["cache-control"] == "no-store"
    assert '<meta http-equiv="refresh" content="5"' in reponse.text
    assert "120 sur 17534" in reponse.text
    assert m._EXPORTS == {comptes["a"]: en_cours}, "la préparation continue"


def test_la_limite_par_heure_LIBERE_le_verrou(comptes, monkeypatch) -> None:
    monkeypatch.setattr(m, "_EXPORTS", {})
    monkeypatch.setattr(m, "_rate_limit_retry_after", lambda **kw: 1200)
    with _client(comptes["a"]) as client:
        reponse = client.get("/settings/account/export.zip", follow_redirects=False)
    assert reponse.status_code == 303 and "err=" in reponse.headers["location"]
    assert m._EXPORTS == {}


def test_le_verrou_se_LIBERE_meme_quand_la_preparation_echoue(comptes, monkeypatch) -> None:
    monkeypatch.setattr(m, "_EXPORTS", {})
    crees: list[str] = []
    vrai = tempfile.mkstemp
    monkeypatch.setattr(m.tempfile, "mkstemp", lambda **kw: (lambda r: crees.append(r[1]) or r)(vrai(**kw)))
    monkeypatch.setattr(m.export_compte, "construire", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("panne")))
    with _client(comptes["a"]) as client:
        reponse = client.get("/settings/account/export.zip", follow_redirects=False)
    assert reponse.status_code == 303 and "err=" in reponse.headers["location"]
    assert m._EXPORTS == {}
    assert crees and not any(os.path.exists(c) for c in crees), "le ZIP inachevé est effacé"


def test_sans_connexion_aucun_export(comptes) -> None:
    with TestClient(m.app) as client:
        reponse = client.get("/settings/account/export.zip", follow_redirects=False)
    assert reponse.status_code in {303, 307, 401} and reponse.headers.get("content-type") != "application/zip"


def test_au_plus_TROIS_exports_par_heure(comptes) -> None:
    with _client(comptes["a"]) as client:
        assert [client.get("/settings/account/export.zip").status_code for _ in range(3)] == [200, 200, 200]
        quatrieme = client.get("/settings/account/export.zip", follow_redirects=False)
    assert quatrieme.status_code == 303 and "mes-donnees" in quatrieme.headers["location"]
    assert "err=" in quatrieme.headers["location"]


@pytest.mark.parametrize("chemin, phrase", [("/privacy", "« Mon compte → Mes données » télécharge toutes vos"),
                                            ("/en/privacy", "“My account → My data” downloads all your data")])
def test_la_confidentialite_dit_ou_exercer_l_acces_et_la_portabilite(chemin, phrase) -> None:
    with TestClient(m.app) as client:
        page = client.get(chemin).text
    assert phrase in " ".join(page.split("10.", 1)[1].split())


def test_le_bouton_est_dans_Mon_compte(comptes) -> None:
    with _client(comptes["a"]) as client:
        page = client.get("/settings/accounts").text
    section = page.split('id="mes-donnees"', 1)[1].split("</section>", 1)[0]
    assert 'href="/settings/account/export.zip"' in section
    # Sans « download » : il cachait la préparation et téléchargeait la page d'erreur au lieu de l'afficher.
    assert "download" not in section.split('href="/settings/account/export.zip"', 1)[1].split(">", 1)[0]
    assert "page d’attente" in section


# ── Le compte chargé (30/11/2026) ────────────────────────────────────────────────────────────
# En production, chaque export durait 70 à 73 s et son manifeste disait « délai atteint » : 725
# fichiers d'analyse copiés, 16 809 laissés de côté. Une cinquantaine de petits JSON par analyse,
# lus un par un dans S3 à ~83 ms chacun.

def test_les_fichiers_d_analyse_se_lisent_EN_PARALLELE(comptes, tmp_path) -> None:
    """Quatre lectures doivent être en cours ensemble pour passer la barrière : lues une par une,
    elles la feraient expirer et les fichiers seraient laissés de côté."""
    barriere = threading.Barrier(4, timeout=5)

    def lent(nom):
        def ouvrir():
            barriere.wait()
            return io.BytesIO(nom.encode())
        return export_compte.Fichier(nom, len(nom), 1, ouvrir)

    fichiers = [lent("analyses/r/%d.json" % i) for i in range(8)]
    with m.DB.session() as db:
        manifeste = export_compte.construire(db, db.get(User, comptes["a"]), tmp_path / "p.zip", fichiers=fichiers,
                                             paralleles=4)
    assert manifeste["analyses"]["fichiers"] == 8 and manifeste["analyses"]["laisses_de_cote"] == []
    with zipfile.ZipFile(tmp_path / "p.zip") as archive:
        assert archive.read("analyses/r/5.json") == b"analyses/r/5.json"


def test_les_lectures_d_avance_restent_sous_leur_PLAFOND_et_un_gros_fichier_part_SEUL(
        comptes, tmp_path, monkeypatch) -> None:
    """Le site a 512 Mo : ce qui est lu d'avance reste borné, un gros fichier part en flux."""
    monkeypatch.setattr(export_compte, "LU_D_AVANCE_MAX", 10)
    monkeypatch.setattr(export_compte, "EN_MEMOIRE_MAX", 50)
    garde, ouverts, pic = threading.Lock(), [0], [0]

    def fichier(nom, contenu, date):
        def ouvrir():
            with garde:
                ouverts[0] += 1
                pic[0] = max(pic[0], ouverts[0])
            time.sleep(0.02)
            with garde:
                ouverts[0] -= 1
            return io.BytesIO(contenu)
        return export_compte.Fichier(nom, len(contenu), date, ouvrir)

    fichiers = [fichier("analyses/petit-%d.json" % i, b"abcd", 100 - i) for i in range(9)]
    fichiers.insert(4, fichier("analyses/gros.json", b"g" * 80, 95.5))
    with m.DB.session() as db:
        manifeste = export_compte.construire(db, db.get(User, comptes["a"]), tmp_path / "m.zip", fichiers=fichiers,
                                             paralleles=8)
    assert manifeste["analyses"]["fichiers"] == 10 and manifeste["analyses"]["octets"] == 9 * 4 + 80
    assert pic[0] <= 2, "10 octets d'avance au plus : deux fichiers de 4"
    with zipfile.ZipFile(tmp_path / "m.zip") as archive:
        assert archive.read("analyses/gros.json") == b"g" * 80


def test_un_fichier_ILLISIBLE_lu_en_parallele_ne_compte_pas_dans_les_octets(comptes, tmp_path) -> None:
    def casse():
        raise ConnectionError("S3 injoignable")

    fichiers = [export_compte.Fichier("analyses/perdu.json", 5, 3, casse), _en_memoire("analyses/a.json", b"aaaaa", 2),
                _en_memoire("analyses/b.json", b"bbbbb", 1)]
    with m.DB.session() as db:
        manifeste = export_compte.construire(db, db.get(User, comptes["a"]), tmp_path / "x.zip", fichiers=fichiers,
                                             paralleles=4, plafond=10)
    assert "analyses/perdu.json" in manifeste["analyses"]["laisses_de_cote"]
    assert manifeste["analyses"]["octets"] == 5 * manifeste["analyses"]["fichiers"]
    with zipfile.ZipFile(tmp_path / "x.zip") as archive:
        assert archive.read("analyses/a.json") == b"aaaaa" and "analyses/perdu.json" not in archive.namelist()


def test_le_suivi_compte_les_fichiers_prepares(comptes, tmp_path) -> None:
    etapes: list[tuple[int, int]] = []
    fichiers = [_en_memoire("analyses/%d.json" % i, b"x", i) for i in range(3)]
    with m.DB.session() as db:
        export_compte.construire(db, db.get(User, comptes["a"]), tmp_path / "s.zip", fichiers=fichiers,
                                 paralleles=2, progres=lambda faits, total: etapes.append((faits, total)))
    assert etapes == [(1, 3), (2, 3), (3, 3)]


def test_une_preparation_LONGUE_affiche_une_page_d_attente_puis_le_ZIP_part_sans_compter(
        comptes, monkeypatch) -> None:
    feu = threading.Event()
    vrai = export_compte.construire
    limites: list[str] = []
    vraie_limite = m._rate_limit_retry_after

    def construire_lent(*a, **k):
        assert k["paralleles"] > 1 and k["delai_s"] >= 600, "la préparation à part a le temps et lit en parallèle"
        feu.wait(10)
        return vrai(*a, **k)

    monkeypatch.setattr(m, "_EXPORTS", {})
    monkeypatch.setattr(m, "_EXPORT_ATTENTE_S", 0.05)
    monkeypatch.setattr(m.export_compte, "construire", construire_lent)
    monkeypatch.setattr(m, "_rate_limit_retry_after", lambda **kw: limites.append(kw["bucket"]) or vraie_limite(**kw))
    with _client(comptes["a"]) as client:
        attente = client.get("/settings/account/export.zip", follow_redirects=False)
        assert attente.status_code == 200 and "text/html" in attente.headers["content-type"]
        assert '<meta http-equiv="refresh" content="5"' in attente.text
        assert 'href="/settings/accounts#mes-donnees"' in attente.text
        export = m._EXPORTS[comptes["a"]]
        feu.set()
        assert export.termine.wait(10)
        chemin = export.chemin
        pret = client.get("/settings/account/export.zip", follow_redirects=False)
    assert pret.status_code == 200 and pret.headers["content-type"] == "application/zip"
    with zipfile.ZipFile(io.BytesIO(pret.content)) as archive:
        assert comptes["email_a"] in archive.read("donnees/users.json").decode("utf-8")
    assert limites == ["account_export"], "revenir chercher le ZIP ne compte pas un nouvel export"
    assert m._EXPORTS == {} and not os.path.exists(chemin)


def test_un_ZIP_pret_que_personne_ne_vient_chercher_est_EFFACE_au_bout_d_une_heure(
        comptes, monkeypatch, tmp_path) -> None:
    oublie = tmp_path / "oublie.zip"
    oublie.write_bytes(b"PK")
    ancien = m._Export()
    ancien.chemin, ancien.fini_a = str(oublie), time.monotonic() - m._EXPORT_GARDE_S - 1
    ancien.termine.set()
    monkeypatch.setattr(m, "_EXPORTS", {"un-autre-compte": ancien})
    with _client(comptes["a"]) as client:
        client.get("/settings/account/export.zip")
    assert not oublie.exists() and "un-autre-compte" not in m._EXPORTS
