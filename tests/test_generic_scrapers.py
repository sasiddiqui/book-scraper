import json

from stores.currency import to_usd
from stores.dartaymiyyah import DarTaymiyyah
from stores.mathjer import Mathjer
from stores.sallastores import Bookshelvess, Suotuor
from stores.shopifypublicscraper import ShopifyPublicScraper
from stores.sitemapldscraper import SitemapLdScraper, find_product_ld, parse_offer
from stores.woostorescraper import WooStoreScraper


def _page(*objects):
    blocks = "".join(
        f'<script type="application/ld+json">{json.dumps(o)}</script>' for o in objects
    )
    return f"<html><head>{blocks}</head><body></body></html>"


# --- currency ---------------------------------------------------------------


def test_to_usd_known_unknown_and_default():
    assert to_usd(100, "GBP") == 133.0
    assert to_usd(10, None, default_currency="SAR") == 2.67
    assert to_usd(10, "xyz") is None


# --- JSON-LD ------------------------------------------------------------------


def test_find_product_ld_in_graph_and_list():
    page = _page(
        {"@type": "WebSite", "name": "x"},
        {"@graph": [{"@type": "BreadcrumbList"}, {"@type": "Product", "name": "Fath al-Bari"}]},
    )
    assert find_product_ld(page)["name"] == "Fath al-Bari"
    assert find_product_ld(_page([{"@type": ["Product", "Book"], "name": "a"}]))["name"] == "a"
    assert find_product_ld("<html></html>") is None


def test_parse_offer_variants():
    assert parse_offer(
        {"offers": {"price": "1,250.50", "priceCurrency": "SAR", "availability": "https://schema.org/InStock"}}
    ) == (1250.5, "SAR", True)
    # zero-priced first offer is skipped; stock from any offer
    assert parse_offer(
        {
            "offers": [
                {"price": 0, "availability": "OutOfStock"},
                {"price": 12, "priceCurrency": "GBP", "availability": "http://schema.org/InStock"},
            ]
        }
    ) == (12.0, "GBP", True)
    assert parse_offer(
        {"offers": {"@type": "AggregateOffer", "lowPrice": "7", "priceCurrency": "USD"}}
    ) == (7.0, "USD", False)
    assert parse_offer(
        {"offers": {"priceSpecification": [{"price": 9, "priceCurrency": "TRY"}]}}
    ) == (9.0, "TRY", False)
    assert parse_offer({}) == (None, None, False)


def test_sitemap_ld_extract_converts_and_cleans():
    scraper = Bookshelvess()
    page = _page(
        {
            "@type": "Product",
            "name": "شرح العمدة &amp; حاشية",
            "image": ["//cdn.salla.sa/x.jpg"],
            "author": {"@type": "Person", "name": "ابن تيمية"},
            "description": "<p>كتاب   في الفقه</p>",
            "offers": {"price": 250, "priceCurrency": "SAR", "availability": "https://schema.org/InStock"},
        }
    )
    book = scraper.extract_book_info(page.encode(), "https://bookshelvess.com/x/p1")
    assert book["title"] == "شرح العمدة & حاشية"
    assert book["price"] == 66.67
    assert book["instock"] is True
    assert book["image"] == "https://cdn.salla.sa/x.jpg"
    assert book["author"] == "ابن تيمية"
    assert book["description"] == "كتاب في الفقه"


def test_sitemap_ld_unknown_currency_or_no_price_skipped():
    scraper = Bookshelvess()
    no_price = _page({"@type": "Product", "name": "a", "offers": {"price": ""}})
    odd_currency = _page({"@type": "Product", "name": "a", "offers": {"price": 5, "priceCurrency": "ZZZ"}})
    assert scraper.extract_book_info(no_price, "u") is None
    assert scraper.extract_book_info(odd_currency, "u") is None


def test_salla_product_url_patterns():
    s = Suotuor()
    assert s.is_product_url("https://suotuor.com/ar/%D8%B4%D8%B1%D8%AD/p1070757605")
    assert not s.is_product_url("https://suotuor.com/en/%D8%B4%D8%B1%D8%AD/p1070757605")
    assert not s.is_product_url("https://suotuor.com/ar/p/about")


def test_collect_product_urls_follows_index_and_lastmod(monkeypatch):
    from datetime import datetime

    scraper = SitemapLdScraper(
        "https://shop.test/", "T", ["https://shop.test/sitemap.xml"], r"/products/"
    )
    docs = {
        "https://shop.test/sitemap.xml": "<sitemapindex><sitemap><loc>https://shop.test/s1.xml</loc></sitemap></sitemapindex>",
        "https://shop.test/s1.xml": (
            "<urlset>"
            "<url><loc>https://shop.test/products/a</loc><lastmod>2026-01-01</lastmod></url>"
            "<url><loc>https://shop.test/products/b</loc><lastmod>2026-06-01T10:00:00+00:00</lastmod></url>"
            "<url><loc>https://shop.test/pages/about</loc></url>"
            "</urlset>"
        ),
    }
    monkeypatch.setattr(scraper, "_get", lambda url: docs[url])
    assert scraper._collect_product_urls(None) == [
        "https://shop.test/products/a",
        "https://shop.test/products/b",
    ]
    assert scraper._collect_product_urls(datetime(2026, 3, 1)) == ["https://shop.test/products/b"]


# --- WooCommerce Store API ---------------------------------------------------------


def _woo_product(**overrides):
    product = {
        "id": 1,
        "name": "Sharh &#8211; Usul",
        "permalink": "https://store.test/product/x",
        "is_in_stock": True,
        "on_sale": False,
        "prices": {"price": "1500", "currency_code": "GBP", "currency_minor_unit": 2},
        "images": [{"src": "https://store.test/x.jpg"}],
        "categories": [{"id": 10}],
    }
    product.update(overrides)
    return product


CATEGORIES = [
    {"id": 1, "parent": 0, "name": "Books"},
    {"id": 10, "parent": 1, "name": "Fiqh"},
    {"id": 2, "parent": 0, "name": "Perfume"},
    {"id": 20, "parent": 2, "name": "Oud"},
    {"id": 160, "parent": 0, "name": "Authors"},
    {"id": 161, "parent": 160, "name": "Ibn Qudamah &#8211; ابن قدامة"},
    {"id": 158, "parent": 0, "name": "Publishers"},
    {"id": 159, "parent": 158, "name": "Dar al-Minhaj"},
]


def _woo(**kwargs):
    scraper = WooStoreScraper("T", "https://store.test", **kwargs)
    scraper._all_categories = CATEGORIES
    return scraper


def test_woo_currency_conversion_and_title_unescape():
    book = _woo(convert_rate=None).extract_book_info(_woo_product())
    assert book["price"] == 19.95
    assert book["title"] == "Sharh – Usul"
    # legacy fixed rate still works
    assert _woo(convert_rate=2).extract_book_info(_woo_product())["price"] == 30.0


def test_woo_zero_price_skipped():
    product = _woo_product(prices={"price": "0", "currency_code": "EGP", "currency_minor_unit": 0})
    assert _woo(convert_rate=None).extract_book_info(product) is None


def test_woo_include_and_exclude_with_descendants():
    excl = _woo(exclude_category_ids=[2])
    assert excl.is_target_product(_woo_product(categories=[{"id": 10}]))
    assert not excl.is_target_product(_woo_product(categories=[{"id": 10}, {"id": 20}]))
    incl = _woo(category_ids=[1])
    assert incl.is_target_product(_woo_product(categories=[{"id": 10}]))
    assert not incl.is_target_product(_woo_product(categories=[{"id": 20}]))


def test_woo_author_and_publisher_from_category_trees():
    scraper = _woo(author_parent_id=160, publisher_parent_id=158)
    book = scraper.extract_book_info(
        _woo_product(categories=[{"id": 10}, {"id": 161}, {"id": 159}])
    )
    assert book["author"] == "Ibn Qudamah – ابن قدامة"
    assert book["publisher"] == "Dar al-Minhaj"


def test_dartaymiyyah_and_mathjer_title_splits():
    dt = DarTaymiyyah()
    dt._all_categories = []
    book = dt.extract_book_info(_woo_product(name="الروض المربع | منصور البهوتي"))
    assert (book["title"], book["author"]) == ("الروض المربع", "منصور البهوتي")

    mj = Mathjer()
    mj._all_categories = []
    book = mj.extract_book_info(_woo_product(name="معالم السنن 1/2 &#8211; دار كتب العلمية"))
    assert (book["title"], book["publisher"]) == ("معالم السنن 1/2", "دار كتب العلمية")


# --- Shopify products.json -----------------------------------------------------------


def _shopify_product(**overrides):
    product = {
        "id": 1,
        "title": "Riyad &amp; al-Salihin",
        "handle": "riyad",
        "vendor": "Dar al-Minhaj",
        "product_type": "Arabic Book",
        "tags": ["Hadith", "author: Imam Nawawi"],
        "body_html": "<p>Classic   collection</p>",
        "images": [{"src": "//cdn.shopify.com/a.jpg"}],
        "variants": [
            {"price": "30.00", "available": False},
            {"price": "25.00", "available": True},
            {"price": "0.00", "available": True},
        ],
    }
    product.update(overrides)
    return product


def test_shopify_product_info():
    scraper = ShopifyPublicScraper(
        "https://shop.test", "S", author_tag_prefixes=["author"], vendor_role="publisher"
    )
    book = scraper.product_info(_shopify_product(), "GBP")
    assert book["url"] == "https://shop.test/products/riyad"
    assert book["title"] == "Riyad & al-Salihin"
    assert book["price"] == 33.25  # cheapest non-zero variant, GBP -> USD
    assert book["instock"] is True
    assert book["image"] == "https://cdn.shopify.com/a.jpg"
    assert book["description"] == "Classic collection"
    assert book["author"] == "Imam Nawawi"
    assert book["publisher"] == "Dar al-Minhaj"


def test_shopify_vendor_ignored_and_filters():
    scraper = ShopifyPublicScraper(
        "https://shop.test",
        "S",
        vendor_role="author",
        ignore_vendors=["dar al-minhaj"],
        include_product_types=["Arabic Book"],
        exclude_tags=["perfume"],
    )
    assert "author" not in scraper.product_info(_shopify_product(), "USD")
    assert scraper.is_book(_shopify_product())
    assert not scraper.is_book(_shopify_product(product_type="Prayer Mat"))
    assert not scraper.is_book(_shopify_product(tags="Perfume, oud"))
    assert scraper.product_info(_shopify_product(variants=[{"price": "0"}]), "USD") is None
