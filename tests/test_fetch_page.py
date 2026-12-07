import asyncio

import pytest

from scraper import AbstractBookScraper, ScraperError


class _Scraper(AbstractBookScraper):
    def extract_book_info(self, soup, url):
        return None

    def is_product_url(self, url):
        return True


class _Response:
    def __init__(self, status):
        self.status = status
        self.headers = {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _Session:
    def __init__(self, status):
        self.status = status
        self.calls = 0

    def get(self, url, headers=None, timeout=None):
        self.calls += 1
        return _Response(self.status)


def test_403_on_product_page_skips_without_retry():
    async def run():
        scraper = _Scraper("https://shop.example", "shop")
        session = _Session(403)
        result = await scraper.fetch_page(session, "https://shop.example/p/1")
        return result, session.calls, scraper.error_count

    result, calls, errors = asyncio.run(run())
    assert result == ("https://shop.example/p/1", None)
    assert calls == 1
    assert errors == 0


def test_403_on_homepage_fails_store():
    async def run():
        scraper = _Scraper("https://shop.example", "shop")
        await scraper.fetch_page(_Session(403), scraper.base_url)

    with pytest.raises(ScraperError):
        asyncio.run(run())
