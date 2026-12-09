# Generic scraper for Shopify stores through the public /products.json endpoint.
# Needs no token (unlike ShopifyScraper, which uses the Storefront API).
# Prices come back in the shop's base currency; it is read from /cart.js unless
# given, and converted to USD with stores.currency.

import html as html_lib
import time
from datetime import datetime, timezone

import requests
from bs4 import BeautifulSoup
from pydantic import ValidationError

from book import Book
from scraper import AbstractBookScraper, ScraperError, check_storefront_open
from stores.currency import to_usd

PAGE_SIZE = 250
MAX_PAGES = 400  # 100k products; a guard against a pagination loop


class ShopifyPublicScraper(AbstractBookScraper):
    """
    base_url: the shop's storefront URL (a custom domain is fine).
    name: source name shown on the site.
    currency: ISO code of the shop's prices; None reads it from /cart.js.
    exclude_product_types / exclude_tags: case-insensitive; products of these
        types or carrying these tags are dropped (gifts, clothing, ...).
    include_product_types: when set, only these product types are kept.
    author_tag_prefixes: tags such as "author:Ibn Kathir" or "Author_Nawawi"
        give the author; matched case-insensitively.
    vendor_role: "author" or "publisher" when the store puts that in Shopify's
        vendor field; vendors in ignore_vendors (the store's own name) are skipped.
    collections: only crawl these collection handles (for stores that also
        sell perfume, clothing, ...). None crawls every product.
    exclude_collections: drop products that are in these collections.
    """

    def __init__(
        self,
        base_url: str,
        name: str,
        currency: str | None = None,
        exclude_product_types: list[str] | None = None,
        include_product_types: list[str] | None = None,
        exclude_tags: list[str] | None = None,
        author_tag_prefixes: list[str] | None = None,
        vendor_role: str | None = None,
        ignore_vendors: list[str] | None = None,
        collections: list[str] | None = None,
        exclude_collections: list[str] | None = None,
        page_delay: float = 1.0,
    ):
        super().__init__(base_url, name, convert_rate=1)
        self.currency = currency
        self.exclude_product_types = {t.lower() for t in exclude_product_types or []}
        self.include_product_types = {t.lower() for t in include_product_types or []}
        self.exclude_tags = {t.lower() for t in exclude_tags or []}
        self.author_tag_prefixes = [p.lower() for p in author_tag_prefixes or []]
        if vendor_role not in (None, "author", "publisher"):
            raise ValueError(f"vendor_role must be author or publisher, not {vendor_role}")
        self.vendor_role = vendor_role
        self.ignore_vendors = {v.strip().lower() for v in ignore_vendors or []}
        self.collections = collections
        self.exclude_collections = exclude_collections
        self.page_delay = page_delay
        self.last_crawl_watermark: datetime | None = None
        self.session = requests.Session()
        self.session.headers.update(
            {
                "User-Agent": self.headers["User-Agent"],
                "Accept": "application/json",
                "Accept-Language": "en-US,en;q=0.9",
            }
        )

    # Shopify throttles bursts (429), sometimes with a bot check page; back off.
    def _get(self, path: str, params: dict | None = None) -> requests.Response:
        delay = 5
        for attempt in range(6):
            response = self.session.get(self.base_url + path, params=params, timeout=60)
            if response.status_code == 200:
                return response
            if response.status_code not in (429, 430, 503):
                break
            retry_after = response.headers.get("Retry-After")
            # Cap the server's hint so one store can't stall the whole run.
            wait = min(int(retry_after), 120) if retry_after and retry_after.isdigit() else delay
            self.logger.warning(
                "%s: HTTP %s on %s, retrying in %ss",
                self.name,
                response.status_code,
                path,
                wait,
            )
            time.sleep(wait)
            delay *= 2
        raise ScraperError(
            f"{self.name} scraper - {path} returned {response.status_code}"
        )

    def test_base_url(self):
        self._get("products.json", {"limit": 1})
        check_storefront_open(self.base_url, self.name, {"User-Agent": self.headers["User-Agent"]})
        return True

    def _shop_currency(self) -> str:
        if self.currency:
            return self.currency
        try:
            currency = self._get("cart.js").json().get("currency")
        except (ScraperError, ValueError):
            currency = None
        if not currency:
            raise ScraperError(f"{self.name} scraper - could not read shop currency")
        self.currency = currency
        return currency

    # --- AbstractBookScraper interface ---------------------------------------

    def is_product_url(self, url: str) -> bool:
        return "/products/" in url

    def extract_book_info(self, soup, url) -> dict | None:
        return None

    # --- product parsing ---------------------------------------------------------

    @staticmethod
    def _tags(product: dict) -> list[str]:
        tags = product.get("tags") or []
        if isinstance(tags, str):
            tags = tags.split(",")
        return [t.strip() for t in tags if t and t.strip()]

    def is_book(self, product: dict) -> bool:
        product_type = (product.get("product_type") or "").strip().lower()
        if product_type in ("gift card", "giftcard", "gift cards") or (
            "gift card" in (product.get("title") or "").lower()
        ):
            return False
        if self.include_product_types and product_type not in self.include_product_types:
            return False
        if product_type in self.exclude_product_types:
            return False
        if self.exclude_tags and {t.lower() for t in self._tags(product)} & self.exclude_tags:
            return False
        return True

    def _author(self, product: dict) -> str | None:
        if not self.author_tag_prefixes:
            return None
        names: list[str] = []
        for tag in self._tags(product):
            lower = tag.lower()
            for prefix in self.author_tag_prefixes:
                if lower.startswith(prefix):
                    name = tag[len(prefix) :].strip(" :_-")
                    if name and name not in names:
                        names.append(name)
        return ", ".join(names) or None

    def product_info(self, product: dict, currency: str) -> dict | None:
        title = html_lib.unescape(product.get("title") or "").strip()
        handle = product.get("handle")
        if not title or not handle:
            return None

        variants = product.get("variants") or []
        prices = []
        for variant in variants:
            try:
                price = float(variant.get("price"))
            except (TypeError, ValueError):
                continue
            if price > 0:
                prices.append(price)
        if not prices:
            return None
        usd = to_usd(min(prices), currency)
        if usd is None:
            return None

        book_info = {
            "url": f"{self.base_url}products/{handle}",
            "source": self.name,
            "title": title,
            "price": usd,
            "instock": any(v.get("available") for v in variants),
        }
        images = product.get("images") or []
        if images and images[0].get("src"):
            src = images[0]["src"]
            book_info["image"] = "https:" + src if src.startswith("//") else src
        body = product.get("body_html")
        if body:
            text = BeautifulSoup(body, "lxml").get_text(" ", strip=True)
            text = " ".join(text.split())
            if text:
                book_info["description"] = text
        author = self._author(product)
        if author:
            book_info["author"] = author
        vendor = " ".join((product.get("vendor") or "").split())
        if self.vendor_role and vendor and vendor.lower() not in self.ignore_vendors:
            book_info.setdefault(self.vendor_role, vendor)
        return book_info

    @staticmethod
    def _parse_dt(value: str | None) -> datetime | None:
        if not value:
            return None
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)

    def _iter_products(self, path: str):
        """Yield every product from a products.json listing, page by page."""
        for page in range(1, MAX_PAGES + 1):
            products = self._get(path, {"limit": PAGE_SIZE, "page": page}).json().get(
                "products"
            ) or []
            yield from products
            if len(products) < PAGE_SIZE:
                return
            time.sleep(self.page_delay)

    def _all_products(self) -> list[dict]:
        if not self.collections:
            return list(self._iter_products("products.json"))
        by_id: dict = {}
        for handle in self.collections:
            for product in self._iter_products(f"collections/{handle}/products.json"):
                by_id.setdefault(product.get("id"), product)
        return list(by_id.values())

    def _excluded_ids(self) -> set:
        ids: set = set()
        for handle in self.exclude_collections or []:
            ids.update(
                p.get("id")
                for p in self._iter_products(f"collections/{handle}/products.json")
            )
        return ids

    async def crawl_product_pages(self, last_crawl_success=None) -> list[dict]:
        self.logger.info("Crawling %s", self.name)
        start = time.time()
        self.test_base_url()
        currency = self._shop_currency()
        excluded_ids = self._excluded_ids()

        since = None
        if last_crawl_success is not None:
            since = (
                last_crawl_success.astimezone(timezone.utc)
                if last_crawl_success.tzinfo
                else last_crawl_success.astimezone().astimezone(timezone.utc)
            )

        watermark: datetime | None = None
        products = self._all_products()
        total = len(products)
        for product in products:
            updated = self._parse_dt(product.get("updated_at"))
            if updated and (watermark is None or updated > watermark):
                watermark = updated
            if since and updated and updated <= since:
                continue
            if product.get("id") in excluded_ids or not self.is_book(product):
                continue
            book_info = self.product_info(product, currency)
            if book_info is None:
                continue
            try:
                self.add_book(Book(**book_info))
            except ValidationError as error:
                self.logger.warning("Could not validate %s: %s", book_info["url"], error)

        self.last_crawl_watermark = watermark
        self.logger.info(
            "Finished crawling %s in %.1fs: %d products, %d books (%s)",
            self.name,
            time.time() - start,
            total,
            len(self.all_books),
            currency,
        )
        return self.all_books
