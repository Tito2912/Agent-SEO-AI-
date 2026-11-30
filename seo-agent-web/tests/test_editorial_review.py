from backend.editorial_review import passages_to_review


SITE = "https://atelier.example"


def test_sources_stay_next_to_the_passage_where_they_are_cited():
    result = passages_to_review(
        '<p>Le tarif est de <strong>19 €</strong>. <a href="/offres">Grille publique</a>.</p>'
        '<p>Résultat garanti après 24h.</p>'
        '<p>Lire aussi <a href="https://other.example/test">un autre guide</a>.</p>',
        site_url=SITE,
    )
    price, promise = result["passages"]
    assert price == {
        "text": "Le tarif est de 19 €. Grille publique.",
        "checks": ["figure", "price"],
        "links": [{"url": SITE + "/offres", "label": "Grille publique"}],
    }
    assert promise == {
        "text": "Résultat garanti après 24h.", "checks": ["figure", "promise"], "links": [],
    }
    assert result["remaining"] == 0


def test_review_does_not_mix_nested_passages_or_take_links_from_code_or_unsafe_schemes():
    result = passages_to_review(
        '<pre>Top 30: <a href="https://ignored.example">Example</a></pre>'
        '<ul><li>Free of charge<ul><li>No risk. '
        '<a href="javascript:alert(1)">Unsafe</a> '
        '<a href="https://a:b@private.example/terms">Credentials</a> '
        '<a href="https://vendor.example/terms">Terms</a>.</li></ul></li></ul>',
        site_url=SITE, title="2026 guide",
    )
    title, price, promise = result["passages"]
    assert title["checks"] == ["figure"]
    assert price == {"text": "Free of charge", "checks": ["price"], "links": []}
    assert promise["checks"] == ["promise"]
    assert promise["links"] == [{"url": "https://vendor.example/terms", "label": "Terms"}]


def test_long_passages_keep_the_first_flag_in_the_excerpt_and_count_the_remaining_passages():
    html = "<p>" + "Long introduction. " * 85 + "The price is $24.</p>" + "<p>Chiffre 2026.</p>" * 21
    result = passages_to_review(html, site_url=SITE)
    assert result["passages"][0]["text"].startswith("…")
    assert "$24" in result["passages"][0]["text"]
    assert len(result["passages"]) == 20
    assert result["remaining"] == 2
