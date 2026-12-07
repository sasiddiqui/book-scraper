import asyncio
from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from scraper import ScraperError
from stores import shopifybooks
from stores.imamghazali import ImamGhazali
from stores.kunuz import Kunuz
from stores.meccabooks import MeccaBooks
from stores.turath import TurathPublishing
from stores.whitethreadpress import WhiteThreadPress


STORES = (
    (MeccaBooks, "SHOPIFY_MECCABOOKS_TOKEN", None),
    (TurathPublishing, "SHOPIFY_TURATH_TOKEN", None),
    (WhiteThreadPress, "SHOPIFY_WHITETHREADPRESS_TOKEN", None),
    (ImamGhazali, "SHOPIFY_IMAMGHAZALI_TOKEN", "store"),
    (Kunuz, "SHOPIFY_KUNUZ_TOKEN", None),
)


def variant(price, available=True, currency="USD"):
    return {"price": price, "available": available, "currency_code": currency}


def product(handle, **overrides):
    return {
        "id": f"gid://shopify/Product/{handle}",
        "handle": handle,
        "title": handle,
        "product_type": "Book",
        "tags": [],
        "vendor": "Catalog Vendor",
        "images": [{"src": "https://cdn.shopify.com/cover.jpg"}],
        "body_html": "<p>Book description.</p>",
        "variants": [variant("12.50")],
        "updated_at": "2026-03-01T10:01:00Z",
        **overrides,
    }


def catalog(monkeypatch, store, rows):
    fetch = Mock(return_value=rows)
    monkeypatch.setattr(shopifybooks, "fetch_shopify_catalog", fetch)
    monkeypatch.setattr(
        shopifybooks, "fetch_shopify_collection_ids", Mock(return_value=set())
    )
    for method in ("test_base_url", "fetch_page"):
        monkeypatch.setattr(
            store, method, Mock(side_effect=AssertionError("unexpected HTML fetch"))
        )
    return fetch


@pytest.mark.parametrize("cls,env,collection", STORES)
def test_each_store_uses_catalog_only_and_resumes_from_product_timestamp(
    monkeypatch, cls, env, collection
):
    store = cls()
    fetch = catalog(
        monkeypatch,
        store,
        [
            product("at-cutoff", updated_at="2026-03-01T11:00:00+01:00"),
            product("changed", author="Author", publisher="Press"),
            product(
                "sold-out",
                tags=None,
                product_type="",
                variants=[variant("12.50", False)],
                updated_at="2026-03-01T11:02:00+01:00",
            ),
        ],
    )
    # PyMongo reads stored dates back as naive UTC.
    result = asyncio.run(store.crawl_product_pages(datetime(2026, 3, 1, 10)))
    assert result == [
        {
            "title": "changed",
            "price": 12.5,
            "url": f"{store.base_url}products/changed",
            "instock": True,
            "source": store.name,
            "image": "https://cdn.shopify.com/cover.jpg",
            "description": "Book description.",
            "author": "Author",
            "publisher": "Press",
        }
    ]
    assert store.last_crawl_watermark == datetime(
        2026, 3, 1, 10, 2, tzinfo=timezone.utc
    )
    args = {"token_env": env, "logger": store.logger}
    if collection is not None:
        args["collection"] = collection
    else:
        args["updated_since"] = datetime(2026, 3, 1, 10, tzinfo=timezone.utc)
    fetch.assert_called_once_with(store.base_url, **args)
    assert asyncio.run(store.crawl_product_pages(store.last_crawl_watermark)) == []


def test_sold_out_shopify_product_is_marked_for_deletion(monkeypatch):
    store = Kunuz()
    catalog(
        monkeypatch,
        store,
        [
            product("sold-out", variants=[variant("12.50", False)]),
            product("in-stock"),
        ],
    )

    books = asyncio.run(store.crawl_product_pages())

    assert [book["title"] for book in books] == ["in-stock"]
    assert store.urls_marked_sold_out == [f"{store.base_url}products/sold-out"]
    assert store.can_prune_catalog is True


def test_mecca_in_stock_when_any_variant_available(monkeypatch):
    store = MeccaBooks()
    catalog(
        monkeypatch,
        store,
        [
            product(
                "formats",
                variants=[
                    variant("10.00", available=False),
                    variant("15.00", available=True),
                ],
            ),
        ],
    )

    books = asyncio.run(store.crawl_product_pages())

    assert len(books) == 1
    assert books[0]["instock"] is True
    assert books[0]["price"] == 15.0
    assert store.urls_marked_sold_out == []


def test_mecca_keeps_books_by_type_or_tag_and_author_from_description(monkeypatch):
    store = MeccaBooks()
    catalog(
        monkeypatch,
        store,
        [
            product(
                "by-type",
                tags=None,
                body_html="<p>Read me.</p><h3>About The Author</h3><p>Ali Khan was born in London.</p>",
            ),
            product("by-tag", product_type="", tags=["cat:books:history"]),
            product("other", product_type="Accessories", tags=["cat:accessories"]),
        ],
    )
    first, second = asyncio.run(store.crawl_product_pages())
    assert first["author"] == "Ali Khan"
    assert first["description"] == "Read me."
    assert first["publisher"] == "Catalog Vendor"
    assert second["title"] == "by-tag"


def test_imam_filters_courses_posters_and_donations_and_uses_body_author(monkeypatch):
    store = ImamGhazali()
    catalog(
        monkeypatch,
        store,
        [
            product(
                "book",
                product_type="",
                body_html="<ul><li>Author: Ali Khan, translated by Zed</li></ul>",
            ),
            product("poster", tags=None, product_type="Poster"),
            product("Gift Meals", tags=None),
            product("class", tags=["Online Course"]),
            product("member", tags=["IGP Membership Course"]),
        ],
    )
    (book,) = asyncio.run(store.crawl_product_pages())
    assert book["title"] == "book"
    assert book["author"] == "Ali Khan"


@pytest.mark.parametrize(
    "cls,expected,collections",
    [
        (MeccaBooks, ["by-type", "member"], ["books"]),
        (
            ImamGhazali,
            ["by-type", "not-member"],
            ["online-courses", "igp-member-courses"],
        ),
    ],
)
def test_tokenless_membership_is_not_authoritative_for_pruning(
    monkeypatch, cls, expected, collections
):
    store = cls()
    catalog(
        monkeypatch,
        store,
        [
            product("by-type", tags=None),
            product("member", product_type="", tags=None),
            product("not-member", product_type="", tags=None),
        ],
    )
    seen = []

    def members(url, handle, **kwargs):
        seen.append(handle)
        return {product("member")["id"]}

    monkeypatch.setattr(shopifybooks, "fetch_shopify_collection_ids", members)
    assert [b["title"] for b in asyncio.run(store.crawl_product_pages())] == expected
    assert seen == collections
    assert store.can_prune_catalog is False


def test_failed_membership_page_never_publishes_catalog(monkeypatch):
    store = MeccaBooks()
    catalog(monkeypatch, store, [product("by-type", tags=None)])
    monkeypatch.setattr(
        shopifybooks,
        "fetch_shopify_collection_ids",
        Mock(side_effect=ScraperError("missing books collection")),
    )
    with pytest.raises(ScraperError, match="missing books collection"):
        asyncio.run(store.crawl_product_pages())
    assert store.all_books == []
    assert store.last_crawl_watermark is None


@pytest.mark.parametrize(
    "cls,expected",
    [
        (TurathPublishing, 5),
        (ImamGhazali, 5),
        (WhiteThreadPress, 20),
        (Kunuz, 26.6),
    ],
)
def test_store_specific_variant_selection(monkeypatch, cls, expected):
    store = cls()
    currency = "GBP" if cls is Kunuz else "USD"
    catalog(
        monkeypatch,
        store,
        [
            product(
                "editions",
                variants=[
                    variant("5.00", False, currency),
                    variant("20.00", True, currency),
                    variant("12.00", True, currency),
                ],
            )
        ],
    )
    (book,) = asyncio.run(store.crawl_product_pages())
    assert book["instock"] is True
    assert book["price"] == expected


@pytest.mark.parametrize(
    "cls,expected",
    [
        (TurathPublishing, "Ali Khan"),
        (WhiteThreadPress, "Ali Khan, Mary Adams"),
    ],
)
def test_turath_and_white_thread_filter_category_tags_from_authors(
    monkeypatch, cls, expected
):
    store = cls()
    rows = [
        product("names", tags=["Softcover", "Ali Khan", "Mary Adams"]),
        product("no-visible-tags", tags=None),
    ]
    if cls is TurathPublishing:
        rows.append(product("course", product_type="On-Demand Course"))
    catalog(monkeypatch, store, rows)
    with_author, no_author = asyncio.run(store.crawl_product_pages())
    assert with_author["author"] == expected
    assert "author" not in no_author


@pytest.mark.parametrize("cls", [Kunuz, TurathPublishing, WhiteThreadPress])
def test_gbp_prices_convert_once(monkeypatch, cls):
    store = cls()
    catalog(
        monkeypatch,
        store,
        [product("gbp", variants=[variant("10.00", currency="GBP")])],
    )
    (book,) = asyncio.run(store.crawl_product_pages())
    assert book["price"] == 13.3


def test_white_thread_extracts_metadata_from_catalog_description_without_tags(
    monkeypatch,
):
    store = WhiteThreadPress()
    body = """
        <table>
          <tr><th>Book Authors</th><td><a>A Khan</a><a>B Khan</a></td></tr>
          <tr><th>Book Publishers</th><td>Example Press</td></tr>
        </table>
    """
    catalog(monkeypatch, store, [product("details", body_html=body, tags=None)])
    (book,) = asyncio.run(store.crawl_product_pages())
    assert book["author"] == "A Khan, B Khan"
    assert book["publisher"] == "Example Press"


@pytest.mark.parametrize("cls,env,collection", STORES)
def test_foreign_currency_never_labeled_as_usd(monkeypatch, cls, env, collection):
    store = cls()
    catalog(
        monkeypatch,
        store,
        [product("foreign", variants=[variant("100.00", currency="JPY")])],
    )
    with pytest.raises(ScraperError):
        asyncio.run(store.crawl_product_pages())
    assert store.last_crawl_watermark is None
