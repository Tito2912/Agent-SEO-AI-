# Pages juridiques — rapport des modifications

Application de l'audit juridique d'octobre 2026, sans nouvel audit. Branche
`claude/noyaru-pages-juridiques` (demande #39), publication validée par le propriétaire le
21 octobre 2026. Les points encore ouverts sont dans `LEGAL-VALIDATION-REQUIRED.md`.

Aucune fonction du service n'a changé : ni Stripe, ni tarifs, quotas, paiements ou remboursements,
ni GitHub, ni corrections automatiques, ni base de données. Le design est celui des pages
existantes.

## Conditions générales (`/terms`, `/en/terms`)

| Section | Modification | Raison (audit) |
| --- | --- | --- |
| 1. Éditeur et objet | L'éditeur est toujours nommé (E-Com Shop, SASU, siège, RCS) ; mention des corrections dans WordPress. | 3.1 : une variable vide faisait disparaître l'éditeur. |
| 3. Prix | Clause TVA réécrite : taxes selon les règles applicables, autoliquidation seulement « lorsque l'opération en relève » (phrase affichée seulement si Stripe calcule la TVA), total présenté avant validation. « TTC » conservé pour les consommateurs. | 1.1 |
| 4. Résiliation de l'abonnement | Titre précisé. | 6 (terminologie) |
| 5. Rétractation | La demande d'exécution immédiate ne fait pas perdre le droit de rétractation ; rétractation et résiliation distinguées. Formulaire conservé. | 1.8 |
| 6. Dépôt, site et modifications | Pull requests « lorsqu'une modification passe par GitHub » ; cas WordPress (application sur demande, rétablissement) ; fusion automatique sans relecture humaine préalable ; limites des contrôles automatisés. | 1.2 |
| 7. Contenus produits par IA (nouveau) | Erreurs possibles, vérification, droits des tiers, absence de garantie de classement, rôle des modifications automatiques. | 1.3 |
| 10. Responsabilité | Plafond professionnel conservé, avec réserve faute lourde, dol et responsabilités qu'une règle impérative interdit de limiter ; garantie légale de conformité conservée. Complété le 21/10/2026 : plafond au moins égal à 1 000 €, pour qu'il ne soit jamais dérisoire (article 1170 du Code civil ; arrêt Faurecia, Cass. com. 29 juin 2010). | 1.4 |
| 11. Données personnelles | Renvoi au rôle de sous-traitant. | 2.1 |
| 12. Litiges et droit applicable | Droit français sans préjudice des règles impératives du pays de résidence ; juridictions compétentes ; clauses professionnelles limitées à leur validité ; médiateur toujours nommé. | 1.5 |
| 13. Modifications | Datation, information des clients avant une modification substantielle, pas d'effet rétroactif, droit de résilier. Complété le 21/10/2026 : raisons valables, sans coût supplémentaire, préavis de 30 jours, résiliation sans frais, et droit du consommateur de mettre fin au contrat dans les 30 jours (articles R212-1 3°, R212-4 et L224-25-26 du Code de la consommation). | 1.7 |
| 14. Langue (nouveau) | Clause de langue proposée par l'audit. | 1.6 |

Les articles 8 à 15 sont renumérotés (un article ajouté avant, un après).

## Politique de confidentialité (`/privacy`, `/en/privacy`)

| Section | Modification | Raison (audit) |
| --- | --- | --- |
| 1. Qui traite vos données | Responsable du traitement et sous-traitant distingués ; renvoi au DPA. | 2.1 |
| 2. Données | Langue d'affichage ; connexions Netlify et WordPress ajoutées (stockées chiffrées, vérifié dans le code). | Exactitude |
| 3. Bases légales | « Comptes & connexions » remplacé par « Mon compte → Vie privée ». | 2.7 |
| 5. Transferts | Décisions d'adéquation, cadre UE–États-Unis pour les entreprises certifiées, clauses contractuelles types, mesures supplémentaires ; description sur demande. Aucune certification affirmée. | 2.2 |
| 6. IA | Données nécessaires à la fonction utilisée ; exclusion de l'entraînement présentée comme dépendant des conditions de chaque fournisseur (et de l'offre pour Gemini). | 2.6 |
| 7. Conservation | Exceptions légales précisées ; journaux : « durée appliquée par l'hébergeur selon l'offre », en attente d'une durée exacte. | 2.3 |
| 8. Cookies | Tableau des trois cookies réellement posés par le code (session 30 jours, protection CSRF 30 jours, langue 1 an) et stockage local (bandeau, historique de l'assistant, recherche de concurrents). | 5 |
| 9. Sécurité | Pull requests validées par défaut, fusion automatique possible après activation. | 2.4 |
| 10. Droits | Réclamation auprès de la CNIL ou d'une autre autorité compétente. | 2.5 |

**Écart corrigé** : l'ancienne page citait « un cookie temporaire pendant une connexion avec
Google ». Le code n'en pose aucun (la connexion Google passe par un paramètre signé) ; il pose en
revanche le cookie de langue `noyaru_lang`, qui n'était pas mentionné.

## Mentions légales (`/mentions-legales`, `/en/mentions-legales`)

- Une ligne par mention : dénomination sociale, forme juridique, capital social (1 €, celui des
  statuts ; le 10 000 € publié du 21/10 au 14/11/2026 était faux, voir plus bas), siège social, immatriculation, TVA intracommunautaire, téléphone, e-mail, directeur de la
  publication, hébergeur. Valeurs reprises de la version en ligne du 20/10/2026. (3.1, 3.2)
- Traduction anglaise avec la terminologie de l'audit (Website Publisher, Registered Office,
  Company Registration Number, EU VAT Identification Number, Publication Director, Hosting
  Provider) ; dénominations officielles françaises gardées (SASU, R.C.S.). (3.3)
- Date de mise à jour ajoutée.

## Intégration bilingue

- Adresses anglaises `/en/terms`, `/en/privacy`, `/en/mentions-legales`, suivant la convention du
  site (`/en` + adresse française) ; les adresses françaises sont inchangées.
- Adresse canonique, balises hreflang (fr, en, x-default) et `og:locale` par langue ; versions
  anglaises au plan du site ; bouton FR/EN ; liens entre documents et pied de page dans la langue
  de la page ; titres et descriptions traduits.
- Libellés anglais du pied de page : Terms and Conditions, Privacy Policy, Legal Notice.
- Page d'inscription : « Retrait à tout moment dans « Mon compte → Vie privée » » (au lieu de
  « Comptes & connexions »), en français et en anglais. (2.7)

## Fichiers

Modifiés :
- `seo-agent-web/templates/terms_public.html`, `privacy_public.html`, `legal_notice_public.html`
- `seo-agent-web/templates/auth_signup.html` (libellé de l'écran)
- `seo-agent-web/backend/app.py` (routes des trois pages : choix de la langue, `_legal_page`)
- `seo-agent-web/backend/i18n.py` (les trois adresses dans `LOCALIZED_PAGES`)
- `seo-agent-web/locales/en.json` (pied de page, inscription, localisations)
- `RUNBOOK.md` (médiateur)
- Tests mis à jour : `test_les_cgu_disent_ce_que_fait_le_code.py`,
  `test_les_consommateurs_ont_leurs_droits.py`, `test_les_mentions_legales_sont_publiees.py`,
  `test_la_confidentialite_nomme_chaque_tiers.py`

Créés :
- `seo-agent-web/backend/legal.py` (éditeur, médiateur, hébergeur, dates : source unique)
- `seo-agent-web/templates/terms_public_en.html`, `privacy_public_en.html`, `legal_notice_public_en.html`
- `seo-agent-web/templates/_legal_styles.html` (mise en forme commune, reprise telle quelle)
- `seo-agent-web/docs/legal/DPA-fr.md`, `DPA-en.md` (brouillons non publiés)
- `seo-agent-web/docs/legal/LEGAL-VALIDATION-REQUIRED.md`, `LEGAL-CHANGES.md`
- `seo-agent-web/tests/test_les_pages_juridiques_sont_bilingues.py`

## Changement de fonctionnement à connaître

L'identité de l'éditeur et le médiateur ne sont plus lus dans les variables Render `LEGAL_ENTITY`,
`LEGAL_MEDIATOR`, `LEGAL_VAT_NUMBER`, `LEGAL_PUBLICATION_DIRECTOR` et `LEGAL_PHONE`, mais dans
`backend/legal.py` : une variable vide ne peut plus effacer une mention obligatoire. Après la
fusion, ces variables ne servent plus ; vous pourrez les supprimer sur Render (sans urgence).
`LEGAL_BACKUP_LOCATION` reste utilisée : si vous la modifiez, prévenez-moi pour que sa traduction
anglaise suive.

## Contrat de traitement des données (DPA) — corrections du 21 octobre 2026

Application d'une analyse juridique du brouillon, sans nouvel audit, en français et en anglais. Le
DPA reste un brouillon non publié ; ses 18 articles et 3 annexes sont conservés. Rien ne change
dans le service.

| Article | Modification |
| --- | --- |
| 1. Parties et acceptation | Acceptation expresse en ligne par une personne habilitée, identification de l'organisation, preuves à conserver (date, version exacte, action d'acceptation), nouvelle acceptation d'une version modifiée. Marqué « à mettre en œuvre et à valider » : le mécanisme n'existe pas dans le service. |
| 5. Données | Données personnelles non anticipées ; la restriction sur les catégories particulières est gardée, sans prétendre qu'elle supprime tout risque. |
| 7. Instructions documentées | Reprise de l'article 28.3.a : transferts compris, traitement exigé par le droit de l'Union ou d'un État membre et information préalable, information immédiate en cas d'instruction contraire au droit de la protection des données. |
| 8. Confidentialité | Engagement de confidentialité ou obligation légale ; accès limité au besoin. Catégories de personnes habilitées à compléter (aucune information confirmée). |
| 9. Sécurité | Mesures techniques et organisationnelles appropriées au risque (article 32) ; aucune certification ni audit indépendant revendiqué. |
| 10. Sous-traitants ultérieurs | Autorisation générale écrite, liste tenue à jour, préavis de 30 jours proposé (à valider), opposition, procédure d'objection, résiliation en cas d'objection non résolue, remplacement urgent, obligations imposées, responsabilité de l'article 28.4. |
| 11. Transferts | Le DPA n'est pas un instrument de transfert du chapitre V ; tableau par prestataire (rôle, région, données, mécanisme, justificatif), tous « à confirmer » ; le module des clauses types se détermine au cas par cas. |
| 12. Droits des personnes | Assistance pour l'accès, la rectification, l'effacement, la limitation, l'opposition et la portabilité ; transmission des demandes reçues ; les demandes sur les traitements propres d'E-Com Shop sont distinguées. |
| 13. Violations de données | Notification sans retard injustifié, informations transmises puis complétées, contenu minimal, contact de suivi ; aucun délai fixe. |
| 14. Assistance | Sécurité, violations, analyses d'impact et consultation préalable (articles 32 à 36). |
| 15. Restitution et suppression | Restitution ou suppression au choix du client ; base active, exports, sauvegardes, copies des sous-traitants ultérieurs et systèmes du client décrits séparément ; 30 jours de sauvegarde « à confirmer » ; restitution complète identifiée comme fonction manquante. |
| 16. Audits | Demande écrite, documentation d'abord, préavis et fréquence proposés (à valider), confidentialité, protection des autres clients, accès limités, frais ; exceptions (incident grave, autorité de contrôle) ; aucun obstacle aux audits exigés par la loi. |
| 17. Responsabilités | Articulation CGU, DPA, RGPD et personnes concernées (article 82) ; le plafond des CGU ne s'applique pas automatiquement ; régime à décider et à valider. |
| Annexe 1 | Finalités et obligations et droits du client ajoutés ; cohérence avec les articles 3 à 6. |
| Annexe 2 | Mesures techniques vérifiées dans le code ; sauvegarde « à confirmer » ; fusion automatique volontaire signalée ; mesures organisationnelles à compléter. |
| Annexe 3 | Rôle et données de chaque sous-traitant ultérieur ; Sentry, SerpAPI et Ahrefs « à confirmer » ; les services connectés par le client ne sont plus exclus d'office. |
| Version anglaise | Mêmes clauses ; terminologie Controller, Processor, Subprocessor, Documented Instructions, Personal Data Breach, Return / Deletion of Personal Data, Technical and Organisational Measures ; orthographe britannique. |

**Décisions contractuelles du 21 octobre 2026.** Le propriétaire a délégué les choix restés
ouverts. Ils sont inscrits dans le DPA à la place des mentions « À VALIDER » :
- preuves d'acceptation gardées pendant l'accord, puis 5 ans (article 1) ;
- liste des sous-traitants ultérieurs sur demande à contact@noyaru.com ; préavis de 30 jours ;
  remboursement au prorata en cas de résiliation après une objection (article 10) ;
- notification d'une violation de données dans les 48 heures, dans la mesure du possible, et
  contact de suivi (article 13) ;
- forme du choix entre restitution et suppression ; restitution des données non exportables en 30
  jours (article 15) ;
- frais des audits sur place (article 16) ;
- régime de responsabilité entre les parties (article 17) ;
- qualification des services connectés par le client (annexe 3).

Le détail et la raison de chaque choix sont dans `LEGAL-VALIDATION-REQUIRED.md`, section 5, avec les
informations qui restent à compléter.

## Évolutions du 2 au 5 novembre 2026 (consignées le 14 novembre)

Publiées au fil des fonctions, sans être reportées ici à l'époque ; reconstituées depuis l'historique
du dépôt (commit entre parenthèses).

**Conditions générales** (date de la page : 4 novembre 2026)

- 03/11 (`238fbe7`) — articles 1, 3 et 6 : Ghost et PrestaShop nommés à côté de WordPress. Objet du
  service (correction « dans votre CMS »), correction décomptée (texte proposé pour le site dans le
  CMS), accès confié (clé Admin API, clé Webservice), modification enregistrée seulement à la demande du
  client et rétablissable depuis son suivi.
- 04/11 (`f68d983`, `abe0f4e`) — mêmes articles : Wix (clé API) puis Webflow (jeton de site).
- Publiées sans le préavis de 30 jours de l'article 13 : ajouts jugés non substantiels. La question posée
  à l'avocat sur ce point a été retirée le 18/11/2026, sur décision du propriétaire.

**Politique de confidentialité**

- 02/11 (`73aa0e4`) — Telegram : notifications internes à l'éditeur (création de compte, abonnement,
  suppression), ligne affichée quand le service est configuré ; pays indiqué : Émirats arabes unis.
- 02/11 (`d47f7ff`) — Google Analytics 4 sur le site public, seulement après « Accepter » : données,
  finalité, prestataire, durées (cookies 13 mois, données 14 mois, choix gardé 6 mois), cookies
  `noyaru_consentement` et `_ga`.
- 02/11 (`5986346`, `1101b8c`) et 04/11 (`f68d983`, `abe0f4e`) — clés d'accès aux CMS chiffrées au
  repos (Ghost, PrestaShop, Wix, Webflow) ; Wix (Israël, États-Unis, Irlande, Japon) et Webflow
  (États-Unis) parmi les prestataires quand le client connecte son site.
- 05/11 (`645d226`, `c1c7d33`) — Cloudflare Turnstile sur le formulaire d'inscription (adresse IP,
  caractéristiques du navigateur et de la connexion ; États-Unis) et la donnée `cf.turnstile.u` qu'il
  garde dans le navigateur.
- 05/11 (`c71ffdb`) — accès et portabilité par « Mon compte → Mes données » (fichier ZIP).
- 05/11 (`4c34d98`, Codex) — Telegram reçoit aussi les demandes privées de validation du propriétaire
  (briefs éditoriaux, résumés de sources, brouillons, décisions).
- 05/11 (`4eefea6`, Codex) — SAV par e-mail : données traitées, Gmail réservée au SAV, envoi par Brevo
  (ou Resend, SendGrid s'ils sont configurés), question réduite transmise à l'IA si une rédaction est
  autorisée, paragraphe SAV en section 6, copies SAV chiffrées et retirées après 30 jours.

## Reconstruction du DPA (6 novembre 2026)

Pour réduire la relecture à payer, le DPA est reconstruit sur les clauses types de la décision d'exécution (UE)
2021/915, dont le texte officiel a été repris par programme depuis EUR-Lex. La numérotation change : partie A
(clauses 1 à 10), annexes I à IV, clauses complémentaires B1 à B7, qui reprennent les décisions du 21 octobre.

Correspondance : articles 2 à 6 → annexe II ; 7 → clause 7.1 et B2 ; 8 et 9 → clause 7.4 et annexe III ; 10 →
clause 7.7 et B3 ; 11 → clause 7.8 et annexe IV ; 12 et 14 → clause 8 et annexe III ; 13 → clause 9 et B4 ; 15 →
clause 10 d) et B5 ; 16 → clause 7.6 et B6 ; 17 → B7 ; article 1 → annexe I et B1.

Deux écarts au texte officiel, nommés dans la présentation du DPA : clause 7.7 e) non reprise, et remplacement
urgent à la clause 7.7 a). Engagements nouveaux pour E-Com Shop : voir `LEGAL-VALIDATION-REQUIRED.md`, section 5.
L'annexe IV retire Google Gemini (désactivé) et Ahrefs (non activé), ajoute PageSpeed et l'usage d'OpenAI pour
les illustrations, et remplit les garanties de transfert à partir du registre DPF et des contrats.

## Confidentialité, sauvegardes et DPA (12 novembre 2026)

- **Politique de confidentialité**, avec l'accord du propriétaire : OpenAI n'est plus présenté comme le
  seul secours d'Anthropic. La ligne OpenAI et le § 6 disent aussi qu'il génère les illustrations
  d'articles, à partir d'une courte description de l'image. Date de la page : 12 novembre 2026.
  Le même jour, avec son accord : la localisation de Sentry devient « Union européenne
  (Allemagne) ; traitement possible aux États-Unis » (article 6.1 de son contrat).
- **Sauvegardes** : une purge des sauvegardes de plus de 30 jours que S3 refuse n'est plus comptée comme
  faite. Elle fait échouer la tâche de sauvegarde, après la sauvegarde du jour.
- **DPA**, encore non publié :
  - annexe I : aucun délégué à la protection des données désigné ;
  - annexe III : procédure écrite de gestion des violations (`PROCEDURE-VIOLATION-DONNEES.md`) ;
  - annexe IV : région d'Amazon S3 (us-east-1) ; description de ce qu'OpenAI reçoit pour une
    illustration, alignée sur la confidentialité.
  - annexe III : mesures confirmées par le propriétaire (double authentification, poste chiffré, clé
    AWS limitée au compartiment, suppression des sauvegardes à 30 jours constatée).
  - annexe I : l'adresse du Client est demandée et gardée à l'acceptation (champ obligatoire).
  - annexe IV : Sentry peut traiter les données hors de l'Union (article 6.1 de son contrat) ;
    l'API PageSpeed de Google sort du tableau des sous-traitants ultérieurs, ses conditions la plaçant
    entre responsables du traitement.

## Capital social (14 novembre 2026)

- **Mentions légales et CGU (article 1), en français et en anglais** : le capital social est de **1 €**,
  celui des statuts du 30/10/2024, confirmé par le propriétaire le 24/10/2026. Les pages affichaient
  10 000 € depuis le 21/10/2026 : la correction préparée le 24/10 (PR #58) n'avait jamais été
  fusionnée. Date des deux pages : 14 novembre 2026.
- Le pied de page des factures Stripe est un réglage du compte Stripe, hors du code : il est à
  corriger dans Stripe par le propriétaire.

## Usage limité des données Google (14 novembre 2026)

- **Politique de confidentialité, section 6, en français et en anglais**, texte validé par le
  propriétaire : un paragraphe « Usage limité des données Google » suit celui du SAV. Il déclare
  l'adhésion à la politique de Google sur les données des utilisateurs (Google API Services User
  Data Policy), y compris ses exigences d'usage limité, comme Google l'exige pour valider l'accès
  Gmail du SAV. La phrase anglaise demandée par Google figure mot pour mot sur les deux pages.
- Engagements écrits, conformes au fonctionnement actuel : données Gmail utilisées seulement pour
  le SAV ; ni vente, ni publicité, ni création, entraînement ou amélioration de modèles d'IA ;
  transmission aux seuls prestataires nommés qui en ont besoin pour le SAV, l'hébergement ou les
  sauvegardes. Date de la page : 14 novembre 2026.

## Agent multi-CMS : publication d'articles et accords (20 novembre 2026)

Texte validé par le propriétaire le 20/11/2026. Il est mis en ligne AVEC la fonctionnalité
(PR #95), jamais avant. La date des deux documents (`legal.UPDATED`) est à recaler sur le jour
de cette mise en ligne.

- **CGU, en français et en anglais** :
  - article 1 : la publication des pages rédigées dans le CMS, le plan d'actions et le suivi des
    résultats par page ;
  - article 3 : la publication d'un article dans le CMS n'est pas décomptée (aucun modèle appelé) ;
  - article 6, accord exprès avant toute modification du site : donné à la demande pour une
    opération manuelle, ou par une case cochée à l'activation d'un mode automatique ;
  - article 6, publication d'un article en deux accords : brouillon, puis publication. Dans
    Webflow, seuls les éléments choisis sont publiés ; dans PrestaShop, la page est activée. Les
    images hébergées par Noyaru ne partent qu'avec un accord, et Noyaru ne supprime aucun article
    publié ;
  - article 6, modes automatiques : un accord vaut pour toutes les tâches du mode, dans le
    périmètre réglé, jusqu'à désactivation. L'élargir demande un nouvel accord ; la désactivation
    n'annule pas une opération déjà transmise ;
  - article 6, preuves d'accord gardées cinq ans à compter de chaque accord.
- **Confidentialité, en français et en anglais** :
  - section 2 : catégorie « Preuves d'accord » ;
  - section 3 : finalité « Prouver vos accords », fondée sur l'intérêt légitime ;
  - section 4 : Wix et Webflow créent et publient les articles validés ; données envoyées, dont
    l'identifiant du membre auteur chez Wix ;
  - section 7 : durée de cinq ans à compter de chaque accord, y compris après la suppression du
    projet ou du compte. Ces preuves sont citées parmi les données qui restent après la
    suppression du compte.
- Code correspondant : `cms_consent.py`, `automation_mandates.py`, migrations 0034 et 0035
  (PR #95).
- Mises en ligne sans l'e-mail de préavis de l'article 13, sur décision du propriétaire.

## Dossier à jour au 30 novembre 2026

Documents internes seulement, aucune page publique modifiée.

- `QUESTIONS-AVOCAT.md` : question 3, adresses masquées dans les messages Telegram depuis le 22/11/2026 ;
  question 9 réécrite (filigrane du fournisseur du modèle, détection, formats exportés, période écoulée).
- `LEGAL-VALIDATION-REQUIRED.md` : adhésion au médiateur et prix toutes taxes comprises réglés (restent l'adresse
  du médiateur et la TVA de la première facture) ; SerpApi sans réponse au 30/11/2026.
- `DPA-fr.md`, `DPA-en.md` (brouillon) : date du constat SerpApi en annexe IV.
- Code correspondant : l'assistant n'envoie plus de réglage d'échantillonnage à Claude
  (`tests/test_les_appels_a_claude_gardent_le_filigrane.py`).

## Points en attente

Voir `LEGAL-VALIDATION-REQUIRED.md`. Les messages de l'application qui citaient encore « Comptes
& connexions » (ancien nom de « Mon compte ») ont été corrigés le 21 octobre 2026 (lot 16 de
traduction et messages GitHub).
