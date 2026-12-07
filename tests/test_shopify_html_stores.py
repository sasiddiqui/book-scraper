import asyncio
from datetime import datetime, timezone
from unittest.mock import Mock

import pytest
import requests

from scraper import ScraperError
from stores import shopifybooks
from stores.abuhanifah import AbuHanifah
from stores.alhidaayah import AlHidayaah
from stores.buraq import Buraq
from stores.jarirbooks import JarirBooks
from stores.jqubookstore import JquBookstore


def offer(price="10.00", currency="USD", available=True):
    return {"price": price, "currency_code": currency, "available": available}


def product(**overrides):
    return {
        "id": "gid://shopify/Product/123",
        "title": "Reader",
        "handle": "reader",
        "online_store_url": None,
        "product_type": "",
        "tags": None,  # Tokenless Storefront API does not expose tags.
        "images": [{"src": "//cdn.shopify.com/reader.jpg"}],
        "variants": [offer()],
        "updated_at": "2026-03-01T10:00:00Z",
        **overrides,
    }


@pytest.mark.parametrize(
    "cls,key,source,currency,price",
    [
        (Buraq, "BURAQ", "Buraq Books", "USD", 10),
        (AbuHanifah, "ABUHANIFAH", "Maktabah Abu Hanifah", "GBP", 13.3),
        (AlHidayaah, "ALHIDAAYAH", "Al-Hidayaah", "GBP", 13.3),
        (JquBookstore, "JQUBOOKSTORE", "JQU Bookstore", "CAD", 7.3),
        (JarirBooks, "JARIRBOOKS", "Jarir Books USA", "USD", 10),
    ],
)
def test_catalog_only_crawl(monkeypatch, cls, key, source, currency, price):
    store = cls()
    token_env = f"SHOPIFY_{key}_TOKEN"
    monkeypatch.delenv(token_env, raising=False)
    calls = []

    def fake_fetch(base_url, **options):
        calls.append((base_url, options))
        return [
            product(
                variants=[
                    offer("1.11", currency, available=False),
                    offer("10.00", currency),
                ],
                body_html="<p><b>Author:</b> A. Writer<br/>Publisher: P. Press</p>",
            ),
            product(handle="sold-out", variants=[offer(available=False)]),
            product(handle="reader-usd", variants=[offer("12.34", "USD")]),
        ]

    monkeypatch.setattr(shopifybooks, "fetch_shopify_catalog", fake_fetch)
    for method in ("test_base_url", "fetch_page", "get_cache", "extract_book_info"):
        monkeypatch.setattr(store, method, pytest.fail)
    # Legacy cache/URL options must not switch back to a page crawl.
    books = asyncio.run(
        store.crawl_product_pages(
            initial_urls=["https://example.com"], use_cached_links="old"
        )
    )

    assert calls == [(store.base_url, {"token_env": token_env, "logger": store.logger})]
    assert [b["price"] for b in books] == [price, 12.34]
    assert books[0] == {
        "url": f"{store.base_url}products/reader",
        "source": source,
        "title": "Reader",
        "price": price,
        "instock": True,
        "author": "A. Writer",
        "publisher": "P. Press",
        "description": "Author: A. Writer Publisher: P. Press",
        "image": "https://cdn.shopify.com/reader.jpg",
    }


def test_book_identifier_keeps_escaped_storefront_path_without_tracking():
    store = Buraq()
    url = f"{store.base_url}products/%d9%81"
    book = store._to_book(
        product(online_store_url=f"{url}?variant=123#details", handle="ف")
    )
    assert book.url == url
    book = store._to_book(
        product(online_store_url="https://brand.myshopify.com/products/reader")
    )
    assert book.url == f"{store.base_url}products/reader"


def test_tokenless_graphql_to_book(monkeypatch):
    store = JquBookstore()
    monkeypatch.delenv(store.token_env, raising=False)
    pages = []
    done = {"hasNextPage": False, "endCursor": None}

    def request(session, method, url, *, json, **kwargs):
        assert method.lower() == "post"
        assert url.startswith(store.base_url + "api/") and url.endswith("/graphql.json")
        assert "X-Shopify-Storefront-Access-Token" not in session.headers
        assert "metafield" not in json["query"] and "tags" not in json["query"]
        pages.append(json["variables"]["after"])
        if pages == [None]:
            connection = {
                "nodes": [
                    {
                        "id": "gid://shopify/Product/123",
                        "title": "Reader",
                        "handle": "reader",
                        "onlineStoreUrl": None,
                        "updatedAt": "2026-03-01T10:00:00Z",
                        "productType": "Book",
                        "vendor": "Retailer",
                        "descriptionHtml": "",
                        "featuredImage": None,
                        "variants": {
                            "pageInfo": done,
                            "nodes": [
                                {
                                    "price": {"amount": "10.00", "currencyCode": "CAD"},
                                    "availableForSale": True,
                                }
                            ],
                        },
                    }
                ],
                "pageInfo": {"hasNextPage": True, "endCursor": "next"},
            }
        else:
            assert pages == [None, "next"]
            connection = {"nodes": [], "pageInfo": done}
        return Mock(status_code=200, json=lambda: {"data": {"products": connection}})

    monkeypatch.setattr(requests.Session, "request", request)
    assert asyncio.run(store.crawl_product_pages()) == [
        {
            "title": "Reader",
            "price": 7.3,
            "url": store.base_url + "products/reader",
            "source": "JQU Bookstore",
            "instock": True,
        }
    ]
    assert pages == [None, "next"]


def test_explicit_fields_override_description_then_vendor():
    data = product(
        body_html="<table><tr><th>By:</th><td>A. Writer</td></tr>"
        "<tr><td>Publisher</td><td>Small Press</td></tr></table>",
        author=" Authenticated writer ",
        vendor="Retailer",
    )
    store = JarirBooks()
    book = store._to_book(data)
    assert (book.author, book.publisher) == ("Authenticated writer", "Small Press")
    assert (
        store._to_book({**data, "author": "", "publisher": " Imprint "}).author
        == "A. Writer"
    )
    assert store._to_book({**data, "publisher": " Imprint "}).publisher == "Imprint"
    assert store._to_book({**data, "body_html": ""}).publisher == "Retailer"
    assert Buraq()._to_book(product(vendor="Retailer")).publisher is None


@pytest.mark.parametrize(
    "data",
    [
        {"title": "Starter Contribution"},
        {"product_type": "World and regional maps"},
        {"tags": ["Wall art"]},
        {"product_type": "DVDs | CDs | eBooks"},
        {"product_type": "Quran recitations"},
    ],
)
def test_jarir_exclusions(data):
    assert JarirBooks()._to_book(product(**data)) is None


def test_jarir_keeps_print_material_in_media_category():
    store = JarirBooks()
    data = product(product_type="Audio & Visual for Kids")
    assert store._to_book({**data, "title": "Read-along book"})
    assert store._to_book(
        {**data, "body_html": "<table><tr><th>Pages:</th><td>31</td></tr></table>"}
    )


def test_jqu_skips_file_products():
    assert JquBookstore()._to_book(product(handle="download-file")) is None
    assert Buraq()._to_book(product(handle="download-file"))


def test_incremental_uses_offsets_and_all_catalog_products(monkeypatch):
    store = AlHidayaah()
    cutoff = datetime(2026, 3, 1, 10)  # UTC-naive datetime from MongoDB
    products = [
        product(handle="equal", updated_at="2026-03-01T07:00:00-03:00"),
        product(handle="changed", updated_at="2026-03-01T09:30:00-01:00"),
        product(handle="older", updated_at="2026-03-01T12:15:00+03:00"),
        product(
            handle="unavailable",
            variants=[offer(available=False)],
            updated_at="2026-03-01T11:00:00Z",
        ),
    ]
    monkeypatch.setattr(shopifybooks, "fetch_shopify_catalog", lambda *a, **k: products)

    books = asyncio.run(store.crawl_product_pages(last_crawl_success=cutoff))
    assert [book["url"] for book in books] == [store.base_url + "products/changed"]
    assert store.last_crawl_watermark == datetime(2026, 3, 1, 11, tzinfo=timezone.utc)
    assert (
        asyncio.run(
            store.crawl_product_pages(last_crawl_success=store.last_crawl_watermark)
        )
        == []
    )


def test_failure_never_commits_partial_results_or_watermark(monkeypatch):
    store = Buraq()
    monkeypatch.setattr(
        shopifybooks, "fetch_shopify_catalog", lambda *a, **k: [product()]
    )
    previous_books = asyncio.run(store.crawl_product_pages())
    watermark = store.last_crawl_watermark

    def incomplete(*args, **kwargs):
        raise ScraperError("Shopify page 2 incomplete")

    monkeypatch.setattr(shopifybooks, "fetch_shopify_catalog", incomplete)
    with pytest.raises(ScraperError, match="page 2"):
        asyncio.run(store.crawl_product_pages(last_crawl_success=watermark))
    assert store.last_crawl_watermark == watermark
    assert store.all_books == previous_books

    later = product(handle="later", updated_at="2026-04-01T10:00:00Z")
    for bad_product in (
        product(updated_at=None),
        {**later, "variants": [offer(currency="XYZ")]},
    ):
        monkeypatch.setattr(
            shopifybooks, "fetch_shopify_catalog", lambda *a, **k: [later, bad_product]
        )
        with pytest.raises(ScraperError):
            asyncio.run(store.crawl_product_pages(last_crawl_success=watermark))
        assert store.last_crawl_watermark == watermark
        assert store.all_books == previous_books

    monkeypatch.setattr(shopifybooks, "fetch_shopify_catalog", lambda *a, **k: [later])
    assert asyncio.run(store.crawl_product_pages(last_crawl_success=watermark))[0][
        "url"
    ].endswith("/later")
    assert store.last_crawl_watermark == datetime(2026, 4, 1, 10, tzinfo=timezone.utc)
