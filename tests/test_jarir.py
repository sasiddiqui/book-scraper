from stores.jarirbooks import JarirBooks


def test_product_urls_are_shopify_handles():
    scraper = JarirBooks()

    assert scraper.is_product_url("https://jarirbooksusa.com/products/iqra")
    assert not scraper.is_product_url("https://cdn.shopify.com/s/files/a.jpg")
    assert not scraper.is_product_url("https://jarirbooksusa.com/123.html")


def test_legacy_catalog_url_detection():
    scraper = JarirBooks()

    assert scraper.is_legacy_catalog_url("https://jarirbooksusa.com/123.html")
    assert not scraper.is_legacy_catalog_url(
        "https://jarirbooksusa.com/products/iqra"
    )
    assert not scraper.is_legacy_catalog_url("https://other.example/123.html")


def test_product_js_book_uses_cents_and_skips_contributions():
    scraper = JarirBooks()
    book = scraper._book_from_product_js(
        {
            "title": "Iqra Arabic Reader",
            "type": "Book",
            "vendor": "IQRA",
            "description": "<p>Level 4</p>",
            "available": True,
            "featured_image": "//cdn.shopify.com/a.jpg",
            "variants": [{"price": 899, "available": True}],
        },
        "https://jarirbooksusa.com/products/iqra",
    )

    assert book["price"] == 8.99
    assert book["publisher"] == "IQRA"
    assert book["description"] == "Level 4"
    assert book["image"] == "https://cdn.shopify.com/a.jpg"
    assert book["instock"] is True
    assert (
        scraper._book_from_product_js(
            {
                "title": "25 LBB starter contribution",
                "variants": [{"price": 2500, "available": True}],
            },
            "https://jarirbooksusa.com/products/contribution",
        )
        is None
    )
