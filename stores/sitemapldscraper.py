# Generic scraper for stores whose product pages carry a schema.org Product in
# JSON-LD (Salla, Zid, Ticimax, Yoast/WooCommerce and many others).
# Product URLs come from the store's XML sitemap(s); each product page is fetched
# once and its JSON-LD gives title, price, currency, availability and image.
# Prices are converted to USD from the JSON-LD priceCurrency (stores.currency).

import asyncio
import html as html_lib
import json
import re
import time
from datetime import datetime
from urllib.parse import unquote

import aiohttp
import requests
from bs4 import BeautifulSoup
from pydantic import ValidationError

from book import Book
from scraper import AbstractBookScraper, ScraperError, _host
from stores.currency import to_usd

LD_RE = re.compile(
    r'<script[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
    re.IGNORECASE | re.DOTALL,
)
LOC_RE = re.compile(r"<loc>\s*(?:<!\[CDATA\[)?\s*([^<\]\s]+)", re.IGNORECASE)
URL_BLOCK_RE = re.compile(r"<url>(.*?)</url>", re.IGNORECASE | re.DOTALL)
LASTMOD_RE = re.compile(r"<lastmod>\s*([^<\s]+)", re.IGNORECASE)
OG_IMAGE_RE = re.compile(
    r'<meta[^>]+property=["\']og:image["\'][^>]+content=["\']([^"\']+)', re.IGNORECASE
)


def iter_ld_objects(page_html: str):
    """Yield every JSON object in the page's ld+json blocks, flattening lists and @graph."""
    for match in LD_RE.finditer(page_html):
        raw = match.group(1).strip()
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            # Some themes emit raw newlines/tabs inside strings.
            try:
                data = json.loads(re.sub(r"[\r\n\t]+", " ", raw))
            except json.JSONDecodeError:
                continue
        stack = [data]
        while stack:
            obj = stack.pop()
            if isinstance(obj, list):
                stack.extend(obj)
            elif isinstance(obj, dict):
                if isinstance(obj.get("@graph"), list):
                    stack.extend(obj["@graph"])
                yield obj


def find_product_ld(page_html: str) -> dict | None:
    for obj in iter_ld_objects(page_html):
        kind = obj.get("@type")
        if kind in ("Product", "Book") or (
            isinstance(kind, list) and ("Product" in kind or "Book" in kind)
        ):
            return obj
    return None


def _first(value):
    if isinstance(value, list):
        return value[0] if value else None
    return value


def _name_of(value) -> str | None:
    """Name from a string, {"name": ...} object, or a list of either."""
    if isinstance(value, list):
        names = [n for n in (_name_of(v) for v in value) if n]
        return ", ".join(dict.fromkeys(names)) or None
    if isinstance(value, dict):
        value = value.get("name")
    if isinstance(value, str):
        value = html_lib.unescape(value).strip()
        return value or None
    return None


def parse_offer(product: dict) -> tuple[float | None, str | None, bool]:
    """Return (price, currency, instock) from a Product's offers."""
    offers = product.get("offers")
    if isinstance(offers, dict):
        offers = [offers]
    if not isinstance(offers, list):
        return None, None, False

    price = currency = None
    instock = False
    for offer in offers:
        if not isinstance(offer, dict):
            continue
        availability = str(offer.get("availability") or "")
        if "InStock" in availability or "LimitedAvailability" in availability:
            instock = True
        if price is not None:
            continue
        raw = offer.get("price", offer.get("lowPrice"))
        spec_currency = None
        if raw in (None, ""):
            spec = _first(offer.get("priceSpecification"))
            if isinstance(spec, dict):
                raw = spec.get("price")
                spec_currency = spec.get("priceCurrency")
        try:
            value = float(str(raw).replace(",", ""))
        except (TypeError, ValueError):
            continue
        if value > 0:
            price = value
            currency = offer.get("priceCurrency") or spec_currency
    return price, currency, instock


def clean_text(value) -> str | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = BeautifulSoup(html_lib.unescape(value), "lxml").get_text(" ", strip=True)
    return " ".join(text.split()) or None


class SitemapLdScraper(AbstractBookScraper):
    """
    base_url: store home page (used for the reachability check).
    name: source name shown on the site.
    sitemap_urls: sitemap or sitemap-index URLs; indexes are followed.
    product_url_re: regex a (percent-decoded) URL must match to be fetched.
    exclude_url_re: optional regex for URLs to skip (e.g. other languages).
    default_currency: used when a page's JSON-LD gives no priceCurrency.
    sitemap_filter_re: when following an index, only child sitemaps matching this.
    """

    def __init__(
        self,
        base_url: str,
        name: str,
        sitemap_urls: list[str],
        product_url_re: str,
        exclude_url_re: str | None = None,
        default_currency: str = "USD",
        sitemap_filter_re: str | None = None,
        batch_size: int = 6,
        batch_delay: float = 0.3,
    ):
        super().__init__(base_url, name, convert_rate=1)
        self.sitemap_urls = sitemap_urls
        self.product_url_re = re.compile(product_url_re)
        self.exclude_url_re = re.compile(exclude_url_re) if exclude_url_re else None
        self.sitemap_filter_re = re.compile(sitemap_filter_re) if sitemap_filter_re else None
        self.default_currency = default_currency
        self.batch_size = batch_size
        self.batch_delay = batch_delay
        self.ERROR_THRESHOLD = 100
        # aiohttp only decodes brotli when the optional brotli package is present.
        self.headers["Accept-Encoding"] = "gzip, deflate"

    # --- hooks for subclasses -------------------------------------------------

    def is_book(self, product: dict, url: str, page_html: str) -> bool:
        """Override to drop non-book products (gifts, prayer mats, ...)."""
        return True

    def extra_fields(self, product: dict, url: str, page_html: str) -> dict:
        """Override to add author/publisher parsed from the page."""
        return {}

    # --- AbstractBookScraper interface ---------------------------------------

    def is_product_url(self, url: str) -> bool:
        decoded = unquote(url)
        if self.exclude_url_re and self.exclude_url_re.search(decoded):
            return False
        return bool(self.product_url_re.search(decoded))

    def extract_book_info(self, page, url: str) -> dict | None:
        page_html = (
            page.decode("utf-8", errors="replace")
            if isinstance(page, (bytes, bytearray))
            else str(page)
        )
        product = find_product_ld(page_html)
        if not product:
            self.logger.warning(f"{self.name}: no Product JSON-LD on {url}")
            return None

        title = _name_of(product.get("name"))
        if not title:
            return None

        price, currency, instock = parse_offer(product)
        if price is None:
            self.logger.warning(f"{self.name}: no price on {url}")
            return None
        usd = to_usd(price, currency, self.default_currency)
        if usd is None:
            self.logger.warning(f"{self.name}: unknown currency {currency} on {url}")
            return None

        if not self.is_book(product, url, page_html):
            return None

        image = _first(product.get("image"))
        if isinstance(image, dict):
            image = image.get("url") or image.get("contentUrl")
        if not image:
            # Some Zid products omit the JSON-LD image but keep og:image.
            og_image = OG_IMAGE_RE.search(page_html)
            image = html_lib.unescape(og_image.group(1)) if og_image else None

        book_info = {
            "url": url,
            "source": self.name,
            "title": title,
            "price": usd,
            "instock": instock,
        }
        if isinstance(image, str) and image.strip():
            image = image.strip()
            book_info["image"] = "https:" + image if image.startswith("//") else image
        author = _name_of(product.get("author"))
        if author:
            book_info["author"] = author
        description = clean_text(product.get("description"))
        if description:
            book_info["description"] = description
        book_info.update(
            {k: v for k, v in self.extra_fields(product, url, page_html).items() if v}
        )
        return book_info

    # --- crawling --------------------------------------------------------------

    def _get(self, url: str, attempts: int = 4) -> str:
        """Fetch a sitemap, retrying slow/throttled responses (Zid answers 408).

        A sitemap that never loads fails the crawl rather than being skipped:
        on a full crawl its products would otherwise be deleted as delisted.
        """
        status = None
        for attempt in range(attempts):
            try:
                response = requests.get(url, headers=self.headers, timeout=60)
                status = response.status_code
                if status == 200:
                    return response.text
                if status not in (408, 429, 500, 502, 503, 504):
                    break
            except requests.RequestException as error:
                status = type(error).__name__
            self.logger.warning(f"{self.name}: sitemap {url} -> {status}, retrying")
            time.sleep(5 * 2**attempt)
        raise ScraperError(f"{self.name} scraper - sitemap {url} returned {status}")

    @staticmethod
    def _parse_lastmod(value: str | None) -> datetime | None:
        if not value:
            return None
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed.replace(tzinfo=None) if parsed.tzinfo else parsed

    def _on_site(self, url: str) -> bool:
        """Only follow http(s) links on the store's own host: a sitemap can
        list anything, and product URLs become links on the site."""
        return url.startswith(("http://", "https://")) and _host(url) == _host(self.base_url)

    def _collect_product_urls(self, last_crawl_success: datetime | None) -> list[str]:
        if last_crawl_success is not None and last_crawl_success.tzinfo:
            last_crawl_success = last_crawl_success.replace(tzinfo=None)

        pending = list(self.sitemap_urls)
        seen_sitemaps: set[str] = set()
        urls: dict[str, None] = {}
        skipped_unchanged = 0

        while pending:
            sitemap_url = html_lib.unescape(pending.pop(0))
            if sitemap_url in seen_sitemaps:
                continue
            seen_sitemaps.add(sitemap_url)
            text = self._get(sitemap_url)

            if re.search(r"<sitemapindex", text, re.IGNORECASE):
                for child in LOC_RE.findall(text):
                    child = html_lib.unescape(child)
                    if self.sitemap_filter_re and not self.sitemap_filter_re.search(child):
                        continue
                    if not self._on_site(child):
                        continue
                    pending.append(child)
                continue

            blocks = URL_BLOCK_RE.findall(text) or LOC_RE.findall(text)
            for block in blocks:
                loc_match = LOC_RE.search(block) if "<loc" in block.lower() else None
                loc = html_lib.unescape(loc_match.group(1) if loc_match else block).strip()
                if not self._on_site(loc) or not self.is_product_url(loc):
                    continue
                if last_crawl_success is not None:
                    lastmod_match = LASTMOD_RE.search(block)
                    lastmod = self._parse_lastmod(
                        lastmod_match.group(1) if lastmod_match else None
                    )
                    if lastmod is not None and lastmod < last_crawl_success:
                        skipped_unchanged += 1
                        continue
                urls[loc] = None

        self.logger.info(
            "%s: %d product URLs from %d sitemap(s) (%d unchanged skipped)",
            self.name,
            len(urls),
            len(seen_sitemaps),
            skipped_unchanged,
        )
        return list(urls)

    async def crawl_product_pages(self, last_crawl_success=None) -> list[dict]:
        self.logger.info("Crawling %s", self.name)
        start = time.time()
        self.test_base_url()

        product_urls = self._collect_product_urls(last_crawl_success)

        async with aiohttp.ClientSession() as session:
            for i in range(0, len(product_urls), self.batch_size):
                batch = product_urls[i : i + self.batch_size]
                results = await asyncio.gather(
                    *(self.fetch_page(session, url, self.base_url) for url in batch),
                    return_exceptions=True,
                )
                for url, result in zip(batch, results):
                    if isinstance(result, Exception):
                        if isinstance(result, ScraperError) and "threshold" in str(result):
                            raise result
                        self.logger.error("Exception while fetching %s: %s", url, result)
                        continue
                    _, content = result
                    if not content:
                        continue
                    try:
                        book_info = self.extract_book_info(content, url)
                        if book_info is None:
                            continue
                        book = Book(**book_info)
                    except ValidationError as error:
                        self.logger.warning("Could not validate %s: %s", url, error)
                        continue
                    self.add_book(book)
                if self.batch_delay:
                    await asyncio.sleep(self.batch_delay)

        self.logger.info(
            "Finished crawling %s in %.1fs: %d books",
            self.name,
            time.time() - start,
            len(self.all_books),
        )
        return self.all_books
