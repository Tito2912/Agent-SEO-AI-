"""Explicit article review, draft creation and publication on a verified CMS connection."""
from __future__ import annotations

import json
from dataclasses import asdict
from datetime import datetime, timezone
from urllib.parse import quote, urlencode
import re
from .cms_content_media import validate_image

from bs4 import BeautifulSoup
from fastapi import APIRouter, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from sqlalchemy import select

from . import cms_publication as workflow, cms_media_workflow, editorial_review
from .cms_commun import CmsError, fingerprint
from .cms_content_adapters import AdapterError, ArticleDraft, get_adapter
from .cms_content_transport import ContentTransport
from .i18n import JSONResponse
from .models import CmsMediaTransfer, IssueTask, UserConnection

router = APIRouter()
LABELS = {"wordpress": "WordPress", "ghost": "Ghost", "webflow": "Webflow",
          "wix": "Wix Blog", "prestashop": "PrestaShop · pages CMS"}


def policy(m, platform):
    # C079: Webflow publishes selected items only; Shopify has no customer surface yet.
    return {"enabled": platform in LABELS, "publish": platform in LABELS}


def require_enabled(m, platform):
    if not policy(m, platform)["enabled"]:
        raise workflow.PublicationError("pilot", "Cette intégration est en préparation. Elle n’est pas encore activée pour les comptes clients.")


def limit_operation(m, project, kind):
    retry = m._rate_limit_retry_after(bucket="cms_content_" + kind, subject=str(project.id), limit=12, window_s=3600)
    if isinstance(retry, int):
        raise workflow.PublicationError("rate_limit", "Plusieurs opérations viennent d’être demandées. Actualisez leur suivi avant de réessayer.")


def app_module():
    from . import app
    return app


def connection_key(project, platform):
    return "CMS_CONTENT_" + platform.upper() + ":" + str(project.id)


def connection(m, project, platform):
    if platform not in LABELS:
        raise HTTPException(404, "unknown_content_platform")
    row = m._user_connection_row(user_id=str(project.owner_user_id), key=connection_key(project, platform))
    if row is None:
        raise workflow.PublicationError("connection", "Connectez votre CMS pour préparer la publication.")
    credentials = json.loads(m._decrypt_secret(row.secret_value))
    return credentials, dict(row.meta or {})


# Ce que dit un contrôle refusé (30/11/2026) : un refus d'accès demande de reconnecter ; une panne
# passagère du CMS ne remet pas la connexion en cause.
ACCESS_LOST = {"acces_refuse", "autre_site"}
CHECK_MESSAGES = {
    "acces_refuse": "Votre CMS refuse désormais cet accès : mot de passe ou jeton révoqué, ou droits retirés. "
                    "Déconnectez la publication, puis reconnectez-la avec un accès valide.",
    "autre_site": "Cette connexion ne désigne plus le site de ce projet. Déconnectez la publication, "
                  "puis reconnectez-la avec l’adresse du site.",
    "injoignable": "Votre CMS n’a pas répondu. La connexion reste enregistrée ; réessayez dans quelques minutes.",
    "limite": "Votre CMS limite les requêtes pour le moment. La connexion reste enregistrée ; "
              "réessayez dans quelques minutes.",
}


def bound_transport(project, platform, credentials):
    transport = ContentTransport(platform, credentials, project_url=project.base_url)
    checked = transport.check()
    if not checked.get("verified"):
        reason = str(checked.get("reason") or "")
        error = workflow.PublicationError(
            "connection", CHECK_MESSAGES.get(reason, "La connexion ne confirme pas l’accès au site de ce projet."))
        error.reason = reason
        raise error
    return transport, checked


def note_check(m, project, platform, *, verified, reason=""):
    """Garde sur la connexion le résultat de son dernier contrôle (30/11/2026).

    Constat de Codex le 28/11 : la démo WordPress avait été réinitialisée, son mot de passe
    d'application ne valait plus, et l'écran affichait encore « Connexion vérifiée »."""
    if not verified and reason not in ACCESS_LOST:
        return
    with m.DB.session() as db:
        row = db.scalar(select(UserConnection).where(UserConnection.user_id == str(project.owner_user_id),
                                                     UserConnection.key == connection_key(project, platform)))
        if row is None:
            return
        meta = dict(row.meta or {})
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        if verified:
            meta["verified_at"] = now
            meta.pop("access_failed_at", None)
            meta.pop("access_failed_reason", None)
        else:
            meta["access_failed_at"] = now
            meta["access_failed_reason"] = reason
        row.meta = meta
        db.commit()


def checked_transport(m, project, platform, credentials):
    """`bound_transport`, dont le résultat reste sur la connexion pour l'écran."""
    try:
        transport, checked = bound_transport(project, platform, credentials)
    except workflow.PublicationError as error:
        note_check(m, project, platform, verified=False, reason=getattr(error, "reason", ""))
        raise
    note_check(m, project, platform, verified=True)
    return transport, checked


def _day(value):
    try:
        return datetime.fromisoformat(str(value)).strftime("%d/%m/%Y")
    except ValueError:
        return ""


def connection_fingerprint(m, credentials):
    return fingerprint(credentials, m._safe_env("SEO_AGENT_SECRET_KEY").encode("utf-8"))


def require_source_note(m, request, slug, task_id):
    note = m._note_d_article(request, slug, task_id)
    if note is None:
        raise workflow.PublicationError("not_found", "Article introuvable.")
    return note


def source_draft(m, request, slug, task_id, language, author, resolve_image=None, validate=None, platform="",
                 note=None):
    if note is None:
        note = require_source_note(m, request, slug, task_id)
    versions = m._versions_servies(note.get("versions") or [], m._dimensions(note.get("images")))
    version = next((v for v in versions if v.get("code") == language), None)
    if version is None:
        raise workflow.PublicationError("language", "Cette version linguistique n’existe plus.")
    body = BeautifulSoup(version["html"], "html.parser")
    title = str(version["titre"])
    leading = body.find(True)
    if leading and leading.name == "h1":
        title = leading.get_text().strip() or title
        leading.decompose()  # The CMS theme supplies the article heading, without the SEO suffix.
    for heading in body.find_all("h1"):
        heading.name = "h2"
    for cell in body.find_all(["td", "th"]):
        if "style" in cell.attrs:
            alignment = re.fullmatch(r"\s*text-align\s*:\s*(left|center|right)\s*;?\s*", str(cell["style"]))
            if alignment:
                cell["align"] = alignment.group(1)
                del cell["style"]
    for image in body.find_all("img"):
        for key in ("decoding", "loading"):
            if image.get(key) in {"async", "sync", "auto", "lazy", "eager"}:
                del image[key]
    if platform == "wix":
        anchors = {h.get("id") for h in body.find_all(re.compile("^h[1-6]$")) if h.get("id")}
        if any(str(a.get("href") or "").startswith("#") and str(a["href"])[1:] in anchors for a in body.find_all("a")):
            raise workflow.PublicationError("format", "Les liens vers les intertitres ne sont pas encore pris en charge dans Wix Blog.")
        for heading in body.find_all(re.compile("^h[1-6]$")):
            heading.attrs.pop("id", None)
    pending = []
    for image in body.find_all("img"):
        source = str(image.get("src") or "")
        for name in m._dimensions(note.get("images")):
            allowed = {"images/" + name, f"/api/projects/{slug}/content/article/{task_id}/images/{name}"}
            if source in allowed:
                if resolve_image is None:
                    raise workflow.PublicationError("media_not_uploaded", "Les images de cet article doivent être transférées dans votre CMS.")
                data = m._image_d_article(request, slug, note, name)
                if data is None:
                    raise workflow.PublicationError("media_missing", "Une image de cet article est introuvable.")
                validate_image(data=data, filename=name, content_type="image/webp")
                image["src"] = "https://media-placeholder.noyaru.invalid/" + name
                pending.append((image, name, data))
                break
    def draft():
        return ArticleDraft(title=title, html=workflow.clean_html(str(body)), slug=version["slug"],
                            excerpt=version.get("description") or "", language=language, author=author)
    initial = draft()
    if validate:
        validate(initial)  # All content and media bytes are valid before the first upload.
    for image, name, data in pending:
        image["src"] = resolve_image(name, data)
    result = draft()
    if validate:
        validate(result)
    return result


def redirect(m, slug, publication_id="", platform="", **message):
    path = f"/projects/{slug}/content/publication" + ("/" + publication_id if publication_id else "")
    if not publication_id and platform in LABELS:
        path += "?platform=" + platform
    return RedirectResponse(m._path_with_flash(path, **message), status_code=303)


@router.get("/projects/{slug}/content/publication")
def publication_home(request: Request, slug: str, platform: str = "wordpress", msg: str = "", err: str = "",
                     version: str = ""):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    if platform not in LABELS:
        raise HTTPException(404, "unknown_content_platform")
    with m.DB.session() as db:
        articles = list(db.scalars(select(IssueTask).where(IssueTask.project_id == project.id,
                         IssueTask.issue_key == m._CONTENT_ARTICLE_KEY).order_by(IssueTask.updated_at.desc()).limit(50)))
        retry_attempts = [cms_media_workflow.retry_token(transfer) for transfer in db.scalars(
            select(CmsMediaTransfer).where(CmsMediaTransfer.project_id == project.id,
                CmsMediaTransfer.platform == platform, CmsMediaTransfer.task_id.in_([row.id for row in articles]),
                CmsMediaTransfer.state == "failed", CmsMediaTransfer.remote_id.is_(None),
                CmsMediaTransfer.remote_url.is_(None)))]
    versions = []
    for article in articles:
        try:
            note = json.loads(article.note or "{}")
        except ValueError:
            continue
        versions.extend({"task_id": article.id, "language": v.get("code"), "title": v.get("titre"),
                         "label": v.get("langue") or v.get("code")}
                        for v in note.get("versions", []) if isinstance(v, dict))
    try:
        _, meta = connection(m, project, platform)
    except workflow.PublicationError:
        meta = {}
    response = m.templates.TemplateResponse("cms_publication.html", {
        "request": request, "project": project, "slug": slug, "platform": platform, "platforms": LABELS,
        "meta": meta, "versions": versions, "msg": msg, "err": err, "policy": policy(m, platform),
        "media_retry_snapshot": ",".join(retry_attempts), "selected_version": version,
        "verified_on": _day(meta.get("verified_at")) if meta else "",
        "failed_on": _day(meta.get("access_failed_at")) if meta else "",
    })
    response.headers["Cache-Control"] = "no-store"
    return response


@router.post("/projects/{slug}/content/publication/connect")
async def publication_connect(request: Request, slug: str):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    form = await request.form()
    platform = str(form.get("platform") or "")
    if platform not in LABELS:
        raise HTTPException(404, "unknown_content_platform")
    if not policy(m, platform)["enabled"]:
        return redirect(m, slug, platform=platform, err="Cette intégration n’est pas encore activée pour les comptes clients.")
    # Only these credentials may be encrypted; no browser-supplied verification state.
    keys = {"wordpress": ("base_url", "username", "password"), "ghost": ("base_url", "key"),
            "shopify": ("shop", "token"), "webflow": ("token", "site_id"),
            "wix": ("token", "site_id"), "prestashop": ("base_url", "key")}[platform]
    credentials = {key: str(form.get(key) or "").strip() for key in keys}
    if any(not value or len(value) > 4000 for value in credentials.values()):
        return redirect(m, slug, platform=platform, err="Complétez les informations de connexion.")
    try:
        limit_operation(m, project, "connect")
        _, checked = bound_transport(project, platform, credentials)
        m._upsert_user_connection(user_id=str(project.owner_user_id), key=connection_key(project, platform),
                                  value=json.dumps(credentials), meta={"provider": platform, "label": checked.get("label", ""),
                                       "destinations": checked.get("destinations") or [],
                                       "verified_at": datetime.now(timezone.utc).isoformat(timespec="seconds")})
        m._audit_log(request, action="cms_content.connect", status="ok", target_type="project", target_id=slug,
                     meta={"platform": platform})
    except (CmsError, AdapterError, workflow.PublicationError):
        return redirect(m, slug, platform=platform, err="La connexion n’a pas pu être vérifiée pour ce site. Vérifiez les droits et l’adresse du CMS.")
    return redirect(m, slug, platform=platform, msg="Connexion vérifiée. Choisissez maintenant l’article et sa destination.")


@router.post("/projects/{slug}/content/publication/disconnect")
def publication_disconnect(request: Request, slug: str, platform: str = Form(default="")):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    if platform not in LABELS:
        raise HTTPException(404, "unknown_content_platform")
    m._delete_user_connection(user_id=str(project.owner_user_id), key=connection_key(project, platform))
    return redirect(m, slug, msg="La connexion de publication a été retirée.")


@router.post("/projects/{slug}/content/publication/prepare")
async def publication_prepare(request: Request, slug: str):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    form = await request.form()
    platform = str(form.get("platform") or "")
    if platform not in LABELS:
        raise HTTPException(404, "unknown_content_platform")
    try:
        limit_operation(m, project, "prepare")
        require_enabled(m, platform)
        task_id, language = str(form.get("version") or "").split("|", 1)
        note = require_source_note(m, request, slug, task_id)
        credentials, _ = connection(m, project, platform)
        transport, checked = checked_transport(m, project, platform, credentials)
        destination = str(form.get("destination") or "")
        destinations = {str(d.get("id")): d for d in checked.get("destinations", [])}
        config = {"destination_label": LABELS[platform]}
        if platform in {"shopify", "webflow"}:
            if destination not in destinations:
                raise workflow.PublicationError("destination", "Choisissez une destination de ce site.")
            if platform == "shopify":
                config = {"blog_id": destination, "destination_label": destinations[destination].get("title") or LABELS[platform]}
            else:
                schema = transport.describe_destination(destination)
                fields = {f["slug"]: f for f in schema.get("fields", []) if f.get("editable", True)}
                body_field = str(form.get("body_field") or "")
                if body_field not in fields or str(fields[body_field].get("type", "")).lower() not in {"richtext", "rich-text"}:
                    raise workflow.PublicationError("mapping", "Choisissez le champ de contenu riche de cette collection.")
                config = {"collection_id": destination,
                          "destination_label": destinations[destination].get("title") or LABELS[platform],
                          "field_mapping": {"title": "name", "slug": "slug", "body": body_field}}
        elif platform == "prestashop":
            config = {**config, "id_lang": str(form.get("id_lang") or ""), "id_shop": str(form.get("id_shop") or "")}
        author = str(form.get("author") or "").strip()[:255]
        approved_media = str(form.get("approved_media") or "") == "true"
        retry_attempts = frozenset()
        if form.get("retry_media") == "true":
            retry_attempts = frozenset(str(form.get("media_retry_snapshot") or "").split(","))
        fp = connection_fingerprint(m, credentials)
        def resolve_image(name, content):
            return cms_media_workflow.image_url(m.DB, project_id=str(project.id), task_id=task_id, platform=platform,
                       connection_fingerprint=fp, name=name, data=content, transport=transport, approved=approved_media,
                       actor_id=str(request.state.user.id), retry_attempts=retry_attempts)
        adapter = get_adapter(platform, transport=transport, config=config)
        draft = source_draft(m, request, slug, task_id, language, author, resolve_image=resolve_image,
                             validate=adapter.validate_draft, platform=platform, note=note)
        revision = (m._version_d_article(note, language) or {}).get("editorial_revision")
        row = workflow.prepare(m.DB, project_id=str(project.id), task_id=task_id, user_id=str(request.state.user.id),
                               platform=platform, language=language, draft=draft, config=config,
                               connection_fingerprint=fp, editorial_revision=revision)
        return redirect(m, slug, row.id)
    except (ValueError, KeyError, CmsError, AdapterError, workflow.PublicationError) as error:
        message = str(error) if isinstance(error, workflow.PublicationError) else "Vérifiez l’article, la destination et les informations requises par votre CMS."
        return redirect(m, slug, platform=platform, err=message)


@router.get("/projects/{slug}/content/publication/{publication_id}")
def publication_review(request: Request, slug: str, publication_id: str, msg: str = "", err: str = ""):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    try:
        row = workflow.load(m.DB, project_id=str(project.id), publication_id=publication_id)
        require_enabled(m, row.platform)
    except workflow.PublicationError:
        raise HTTPException(404, "publication_not_found") from None
    article = row.data["article"]
    note = m._note_d_article(request, slug, row.task_id) or {}
    version = m._version_d_article(note, row.language)
    editable = row.state == "prepared" and not row.remote_id and version is not None
    changed = (version or {}).get("editorial_revision") != row.data.get("editorial_revision")
    edit_url = ""
    if editable:
        task = quote(row.task_id, safe="")
        language = quote(row.language, safe="")
        edit_url = f"/projects/{slug}/content/article/{task}/edit/{language}?" + urlencode({"publication": row.id})
    prepare_url = f"/projects/{slug}/content/publication?" + urlencode(
        {"platform": row.platform, "version": f"{row.task_id}|{row.language}"})
    response = m.templates.TemplateResponse("cms_publication_review.html", {
        "request": request, "project": project, "slug": slug, "publication": row,
        "editorial_review": editorial_review.passages_to_review(
            str(article.get("html") or ""), site_url=str(project.base_url or ""), title=str(article.get("title") or "")),
        "platform_label": LABELS.get(row.platform, row.platform), "msg": msg, "err": err,
        "edit_url": edit_url, "prepare_url": prepare_url,
        "editorial_changes_pending": changed and row.state in {"prepared", "draft"},
    })
    response.headers["Cache-Control"] = "no-store"
    return response


@router.get("/api/projects/{slug}/content/destinations/{destination}")
def publication_destination_fields(request: Request, slug: str, destination: str):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    try:
        credentials, _ = connection(m, project, "webflow")
        transport, _ = bound_transport(project, "webflow", credentials)
        result = transport.describe_destination(destination)
    except (CmsError, AdapterError, workflow.PublicationError):
        raise HTTPException(400, "destination_unavailable") from None
    return JSONResponse(result, headers={"Cache-Control": "no-store"})


@router.get("/projects/{slug}/content/publication/{publication_id}/preview")
def publication_preview(request: Request, slug: str, publication_id: str):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    try:
        row = workflow.load(m.DB, project_id=str(project.id), publication_id=publication_id)
        require_enabled(m, row.platform)
    except workflow.PublicationError:
        raise HTTPException(404, "publication_not_found") from None
    return HTMLResponse(row.data["article"]["html"], headers={"Cache-Control": "no-store",
        "Content-Security-Policy": "sandbox; default-src 'none'; img-src https:; frame-ancestors 'self'",
        "X-Frame-Options": "SAMEORIGIN", "X-Robots-Tag": "noindex, nofollow", "Referrer-Policy": "no-referrer"})


@router.post("/projects/{slug}/content/publication/{publication_id}/execute")
def publication_execute(request: Request, slug: str, publication_id: str,
                        operation: str = Form(default=""), approved: bool = Form(default=False)):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    try:
        limit_operation(m, project, "execute")
        row = workflow.load(m.DB, project_id=str(project.id), publication_id=publication_id)
        require_enabled(m, row.platform)
        note = require_source_note(m, request, slug, row.task_id)
        revision = (m._version_d_article(note, row.language) or {}).get("editorial_revision")
        if revision != row.data.get("editorial_revision"):
            raise workflow.PublicationError("content_changed", "L’article a changé. Préparez un nouvel aperçu.")
        credentials, _ = connection(m, project, row.platform)
        transport, _ = checked_transport(m, project, row.platform, credentials)
        fp = connection_fingerprint(m, credentials)
        def resolve_image(name, content):
            return cms_media_workflow.image_url(m.DB, project_id=str(project.id), task_id=row.task_id, platform=row.platform,
                       connection_fingerprint=fp, name=name, data=content, transport=transport, approved=False)
        adapter = get_adapter(row.platform, transport=transport, config=row.data["config"])
        draft = source_draft(m, request, slug, row.task_id, row.language, row.data["article"].get("author", ""),
                             resolve_image=resolve_image, validate=adapter.validate_draft, platform=row.platform, note=note)
        workflow.execute(m.DB, project_id=str(project.id), publication_id=publication_id, operation=operation,
                         adapter=adapter, connection_fingerprint=fp,
                         current_article_digest=workflow.digest(asdict(draft)), approved=approved,
                         actor_id=str(request.state.user.id), source_note_digest=workflow.digest(note))
        m._audit_log(request, action="cms_content." + operation, status="ok", target_type="project", target_id=slug)
        return redirect(m, slug, publication_id, msg="Le suivi de publication a été actualisé.")
    except (CmsError, AdapterError, workflow.PublicationError) as error:
        if isinstance(error, workflow.PublicationError) and error.code == "not_found":
            raise HTTPException(404, "publication_not_found") from None
        return redirect(m, slug, publication_id, err=str(error) if isinstance(error, workflow.PublicationError)
                        else "La connexion au CMS n’a pas pu être vérifiée.")


@router.post("/projects/{slug}/content/publication/{publication_id}/refresh")
def publication_refresh(request: Request, slug: str, publication_id: str, candidate_id: str = Form(default="")):
    m = app_module()
    project = m._db_project_or_404(request, slug)
    try:
        limit_operation(m, project, "refresh")
        row = workflow.load(m.DB, project_id=str(project.id), publication_id=publication_id)
        require_enabled(m, row.platform)
        credentials, _ = connection(m, project, row.platform)
        if row.data["connection"] != connection_fingerprint(m, credentials):
            raise workflow.PublicationError("connection_changed", "La connexion a changé. Vérifiez le résultat directement dans votre CMS.")
        transport, _ = checked_transport(m, project, row.platform, credentials)
        adapter = get_adapter(row.platform, transport=transport, config=row.data["config"])
        workflow.reconcile(m.DB, project_id=str(project.id), publication_id=publication_id, adapter=adapter,
                           candidate_id=candidate_id.strip() if isinstance(candidate_id, str) else "")
        return redirect(m, slug, publication_id, msg="Le résultat a été relu dans votre CMS, sans nouvelle écriture.")
    except (CmsError, AdapterError, workflow.PublicationError) as error:
        if isinstance(error, workflow.PublicationError) and error.code == "not_found":
            raise HTTPException(404, "publication_not_found") from None
        return redirect(m, slug, publication_id, err=str(error) if isinstance(error, workflow.PublicationError)
                        else "Le CMS n’a pas pu être relu.")
