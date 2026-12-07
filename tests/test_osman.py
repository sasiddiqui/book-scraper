from datetime import datetime

from stores.osman import OsmanScraper

INDEX = """<?xml version="1.0"?>
<sitemapindex>
  <sitemap><loc>https://osmanbooks.com/product-sitemap1.xml</loc></sitemap>
</sitemapindex>
"""

CHILD = """<?xml version="1.0"?>
<urlset>
  <url>
    <loc>https://osmanbooks.com/product/kitab/</loc>
    <lastmod>2026-02-05T16:29:28+00:00</lastmod>
  </url>
  <url>
    <loc>https://osmanbooks.com/wp-content/uploads/a.jpg</loc>
  </url>
</urlset>
"""


class _Response:
    def __init__(self, text):
        self.text = text
        self.status_code = 200

    def raise_for_status(self):
        return None


def test_incremental_skips_unchanged_sitemap_entries(monkeypatch):
    calls = []

    def fake_get(url, headers=None, timeout=None):
        calls.append(url)
        if url.endswith("sitemap_index.xml"):
            return _Response(INDEX)
        return _Response(CHILD)

    monkeypatch.setattr("stores.osman.requests.get", fake_get)

    scraper = OsmanScraper()
    urls = scraper._collect_product_urls(datetime(2026, 4, 20))

    assert urls == []
    assert scraper.can_prune_catalog is False
    assert calls.count("https://osmanbooks.com/product-sitemap1.xml") == 1


def test_full_collect_reads_all_product_urls(monkeypatch):
    def fake_get(url, headers=None, timeout=None):
        if url.endswith("sitemap_index.xml"):
            return _Response(INDEX)
        return _Response(CHILD)

    monkeypatch.setattr("stores.osman.requests.get", fake_get)

    scraper = OsmanScraper()
    urls = scraper._collect_product_urls(None)

    assert urls == ["https://osmanbooks.com/product/kitab/"]
    assert scraper.can_prune_catalog is True
