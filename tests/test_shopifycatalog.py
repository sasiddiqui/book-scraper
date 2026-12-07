from datetime import datetime

import pytest

from scraper import ScraperError
from stores import shopifycatalog as catalog
from stores.shopifycatalog import shopify_unit_price


def test_legacy_ajax_price_units():
    assert shopify_unit_price("12.99") == 12.99
    assert shopify_unit_price(1299) == 12.99


def connection(nodes, after=None):
    return {
        "nodes": nodes,
        "pageInfo": {"hasNextPage": after is not None, "endCursor": after},
    }


def variant(amount="5.20", available=True):
    return {
        "price": {"amount": amount, "currencyCode": "USD"},
        "availableForSale": available,
    }


def product(handle="a", **kwargs):
    return {
        "id": f"gid://shopify/Product/{handle}",
        "title": handle,
        "handle": handle,
        "onlineStoreUrl": f"https://shop.example/products/{handle}",
        "updatedAt": "2026-10-12T19:00:00Z",
        "vendor": "Press",
        "productType": "Books",
        "descriptionHtml": "<p>text</p>",
        "featuredImage": {"url": "https://cdn.example/book"},
        "variants": connection([variant()]),
        **kwargs,
    }


class Response:
    def __init__(self, payload, status=200, **headers):
        self.payload = payload
        self.status_code = status
        self.headers = headers

    def json(self):
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload


def fake_session(monkeypatch, *responses):
    queue = iter(responses)
    calls = []

    class Session:
        def __init__(self):
            self.headers = {}

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def post(self, url, *, json, timeout, allow_redirects):
            assert timeout and not allow_redirects
            calls.append((url, json, self.headers.copy()))
            return next(queue)

    monkeypatch.setattr(catalog.requests, "Session", Session)
    return calls


def page(*nodes, after=None):
    return Response({"data": {"products": connection(list(nodes), after)}})


def test_tokenless_pagination_including_extra_variants(monkeypatch):
    a = product(variants=connection([variant(available=False)], "v1"))
    calls = fake_session(
        monkeypatch,
        page(a, after="p1"),
        Response({"data": {"node": {"variants": connection([variant("3.55")])}}}),
        page(product("b")),
    )
    a, b = catalog.fetch_shopify_catalog("https://shop.example/")
    assert a["updated_at"] == "2026-10-12T19:00:00Z"
    assert a["variants"] == [
        {"price": "5.20", "currency_code": "USD", "available": False},
        {"price": "3.55", "currency_code": "USD", "available": True},
    ]
    assert a["tags"] is None and a["body_html"] == "<p>text</p>"
    assert a["images"] == [{"src": "https://cdn.example/book"}]
    assert b["handle"] == "b"
    assert [c[1]["variables"]["after"] for c in calls] == [None, "v1", "p1"]
    assert calls[1][1]["variables"]["id"] == a["id"]
    for url, body, headers in calls:
        assert url == "https://shop.example/api/2026-10/graphql.json"
        assert "Access-Token" not in repr(headers)
        assert "metafield" not in body["query"] and "tags" not in body["query"]


def test_token_and_named_collection_stay_scoped(monkeypatch):
    monkeypatch.setenv("SHOPIFY_EXAMPLE_TOKEN", "merchant-public-token")
    row = product(
        tags=["book"],
        author={"type": "list.single_line_text_field", "value": '["A","B"]'},
        publisher={
            "type": "metaobject_reference",
            "value": "gid://shopify/Metaobject/1",
        },
    )
    calls = fake_session(
        monkeypatch, Response({"data": {"collection": {"products": connection([row])}}})
    )
    (out,) = catalog.fetch_shopify_catalog(
        "https://shop.example", collection="store", token_env="SHOPIFY_EXAMPLE_TOKEN"
    )
    assert (
        out["author"] == "A, B" and out["publisher"] is None and out["tags"] == ["book"]
    )
    _, body, headers = calls[0]
    assert headers["X-Shopify-Storefront-Access-Token"] == "merchant-public-token"
    assert (
        "collection(handle: $collection)" in body["query"] and "tags" in body["query"]
    )
    assert body["variables"]["collection"] == "store"


@pytest.mark.parametrize(
    "failure",
    [
        Response(None, 403),
        Response(None, 401),
        Response(None, 430),
        Response(None, 302),
        Response(ValueError()),
        Response({}),
        Response(
            {
                "data": {"products": connection([])},
                "errors": [{"message": "Access denied"}],
            }
        ),
        Response({"data": {"products": {"nodes": []}}}),
    ],
)
def test_page_failure_never_returns_partial_catalog(monkeypatch, failure):
    calls = fake_session(monkeypatch, page(product(), after="p1"), failure)
    with pytest.raises(ScraperError):
        catalog.fetch_shopify_catalog("https://shop.example")
    assert len(calls) == 2


def test_missing_collection_is_not_empty_catalog(monkeypatch):
    fake_session(monkeypatch, Response({"data": {"collection": None}}))
    with pytest.raises(ScraperError, match="collection 'store' not available"):
        catalog.fetch_shopify_catalog("https://shop.example", collection="store")


def test_standalone_health_check_stops_after_first_api_page(monkeypatch):
    from stores.imamghazali import ImamGhazali

    store = ImamGhazali()
    monkeypatch.delenv(store.token_env, raising=False)
    calls = fake_session(
        monkeypatch,
        Response(
            {"data": {"collection": {"products": connection([product()], "more")}}}
        ),
    )
    assert store.test_base_url() is True
    assert len(calls) == 1
    assert calls[0][1]["variables"] == {
        "first": 1,
        "after": None,
        "collection": "store",
    }


def test_incremental_query_converts_offset_and_rounds_down(monkeypatch):
    calls = fake_session(monkeypatch, page())
    catalog.fetch_shopify_catalog(
        "https://shop.example",
        updated_since=datetime.fromisoformat("2026-03-03T08:30:10.555+02:00"),
    )
    body = calls[0][1]
    assert body["variables"]["search"] == "updated_at:>='2026-03-03T06:30:10Z'"
    assert "sortKey: UPDATED_AT" in body["query"]


def test_complete_public_collection_membership(monkeypatch):
    def members(nodes, after=None):
        return Response(
            {
                "data": {
                    "collection": {
                        "products": connection([{"id": n} for n in nodes], after)
                    }
                }
            }
        )

    calls = fake_session(monkeypatch, members(["one", "two"], "c1"), members(["three"]))
    assert catalog.fetch_shopify_collection_ids("https://shop.example", "books") == {
        "one",
        "two",
        "three",
    }
    assert [c[1]["variables"] for c in calls] == [
        {"collection": "books", "after": None},
        {"collection": "books", "after": "c1"},
    ]


def test_repeated_cursor_aborts(monkeypatch):
    fake_session(
        monkeypatch, page(product(), after="p1"), page(product("b"), after="p1")
    )
    with pytest.raises(ScraperError, match="cursor"):
        catalog.fetch_shopify_catalog("https://shop.example")


def test_rate_limit_retries_same_page(monkeypatch):
    waits = []
    monkeypatch.setattr(catalog.time, "sleep", waits.append)
    calls = fake_session(
        monkeypatch,
        Response(None, 429, **{"Retry-After": "60"}),
        Response({"errors": [{"extensions": {"code": "THROTTLED"}}]}),
        page(),
    )
    assert catalog.fetch_shopify_catalog("https://shop.example") == []
    assert waits == [60, 4]
    assert all(c == calls[0] for c in calls)


def test_long_retry_after_defers_without_retry(monkeypatch):
    calls = fake_session(monkeypatch, Response(None, 503, **{"Retry-After": "3600"}))
    with pytest.raises(ScraperError, match="defer"):
        catalog.fetch_shopify_catalog("https://shop.example")
    assert len(calls) == 1
