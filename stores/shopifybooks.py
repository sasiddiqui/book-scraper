"""Book mapping for stores whose entire crawl comes from the Shopify catalog."""

import asyncio
import re
from datetime import datetime, timezone
from decimal import Decimal
from urllib.parse import urljoin, urlsplit, urlunsplit

from bs4 import BeautifulSoup

from book import Book
from scraper import AbstractBookScraper, ScraperError, reset_catalog_run
from stores.shopifycatalog import (
    check_shopify_catalog,
    fetch_shopify_catalog,
    fetch_shopify_collection_ids,
)


# Book prices are stored in USD. Use the currency of the actual offer, not the
# storefront's country: Shopify Markets can already return a USD price.
USD_RATES = {"USD": Decimal("1"), "GBP": Decimal("1.33"), "CAD": Decimal("0.73")}
LABELS = {"author": "author", "by": "author", "publisher": "publisher"}
LABEL_LINE = re.compile(r"^(author|by|publisher)\s*:\s*(.+)$", re.I)


def _description_fields(html: str) -> dict[str, str]:
    if not html:
        return {}
    soup = BeautifulSoup(html, "html.parser")
    description = " ".join(soup.get_text(" ", strip=True).split())
    fields = {"description": description} if description else {}

    for row in soup.select("tr"):
        cells = row.find_all(["th", "td"], recursive=False)
        if len(cells) == 2:
            label = cells[0].get_text(strip=True).rstrip(":").strip().casefold()
            value = cells[1].get_text(" ", strip=True)
            if label in LABELS and value:
                fields[LABELS[label]] = value
    for block in soup.find_all(["br", "p", "div", "li"]):
        block.insert_before("\n")
        block.insert_after("\n")
    for line in soup.get_text().splitlines():
        match = LABEL_LINE.fullmatch(" ".join(line.split()))
        if match:
            fields.setdefault(LABELS[match[1].casefold()], match[2])
    return fields


def _utc(value: datetime) -> datetime:
    # PyMongo returns UTC-naive datetimes by default.
    return (
        value.astimezone(timezone.utc)
        if value.tzinfo
        else value.replace(tzinfo=timezone.utc)
    )


class ShopifyBookStore(AbstractBookScraper):
    token_env: str
    vendor_is_publisher = False
    collection = None
    tag_fallback_collections = ()

    def __init__(self, base_url: str, name: str, convert_rate=1):
        super().__init__(base_url, name, convert_rate)
        self.last_crawl_watermark: datetime | None = None
        self.can_prune_catalog = False

    def test_base_url(self):
        return check_shopify_catalog(
            self.base_url,
            collection=self.collection,
            token_env=self.token_env,
            logger=self.logger,
        )

    def is_product_url(self, url: str) -> bool:
        parts = urlsplit(url)
        return (
            parts.scheme in ("https", "http")
            and (parts.hostname or "").removeprefix("www.")
            == urlsplit(self.base_url).hostname.removeprefix("www.")
            and "/products/" in parts.path
        )

    def extract_book_info(self, soup, url):
        raise NotImplementedError(
            "This store uses Shopify catalog records, not product pages"
        )

    def _product_url(self, product: dict) -> str:
        # Preserve the storefront URL's path/escaping (important for Arabic
        # handles). Never use the GraphQL ID as the stored book identifier.
        url = product.get("online_store_url")
        if url and self.is_product_url(url):
            parts = urlsplit(url)
            return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
        handle = (product.get("handle") or "").strip()
        if not handle:
            raise ScraperError(f"{self.name}: missing product URL and handle")
        return f"{self.base_url}products/{handle}"

    def _is_book(self, product: dict, url: str) -> bool:
        return True

    def _to_book(self, product: dict) -> Book | None:
        url = self._product_url(product)
        if not self._is_book(product, url):
            return None
        variants = product["variants"]
        if not variants:
            return None
        variant = next((v for v in variants if v["available"]), variants[0])
        currency = variant["currency_code"]
        if currency not in USD_RATES:
            raise ScraperError(
                f"{self.name}: no USD conversion for {currency!r} on {url}"
            )
        price = Decimal(variant["price"]) * USD_RATES[currency]
        if not price.is_finite() or price < 0:
            raise ScraperError(f"{self.name}: invalid price on {url}")
        title = (product.get("title") or "").strip()
        if not title:
            raise ScraperError(f"{self.name}: missing title on {url}")

        fields = _description_fields(product.get("body_html") or "")
        for key in ("author", "publisher"):
            explicit = (product.get(key) or "").strip()
            if explicit:
                fields[key] = explicit
        if self.vendor_is_publisher and (
            vendor := (product.get("vendor") or "").strip()
        ):
            fields.setdefault("publisher", vendor)
        images = product.get("images") or []
        if images and images[0].get("src"):
            fields["image"] = urljoin(self.base_url, images[0]["src"])
        return Book(
            url=url,
            source=self.name,
            title=title,
            price=round(price, 2),
            instock=variant["available"],
            **fields,
        )

    def _catalog(self, cutoff):
        options = {"token_env": self.token_env, "logger": self.logger}
        if self.collection:
            options["collection"] = self.collection
        elif cutoff is not None:
            options["updated_since"] = cutoff
        catalog = fetch_shopify_catalog(self.base_url, **options)
        if not self.tag_fallback_collections or not any(
            p["tags"] is None for p in catalog
        ):
            return catalog, True

        # These shops publish collections for books/courses. Membership is useful
        # when tags aren't visible, but isn't proof that an absent book was delisted.
        ids = set()
        for handle in self.tag_fallback_collections:
            ids.update(
                fetch_shopify_collection_ids(self.base_url, handle, logger=self.logger)
            )
        return [
            dict(p, in_filter_collection=p["id"] in ids) if p["tags"] is None else p
            for p in catalog
        ], False

    async def crawl_product_pages(
        self, last_crawl_success=None, initial_urls=None, use_cached_links=None
    ) -> list[dict]:
        reset_catalog_run(self)
        cutoff = _utc(last_crawl_success) if last_crawl_success is not None else None
        catalog, authoritative = await asyncio.to_thread(self._catalog, cutoff)
        watermark = cutoff
        books = []
        for product in catalog:
            try:
                updated = _utc(
                    datetime.fromisoformat(product["updated_at"].replace("Z", "+00:00"))
                )
            except (KeyError, AttributeError, ValueError) as error:
                raise ScraperError(
                    f"{self.name}: missing or invalid Shopify updated_at"
                ) from error
            if cutoff is not None and updated <= cutoff:
                continue
            watermark = max(watermark, updated) if watermark is not None else updated
            book = self._to_book(product)
            if book is None:
                continue
            if not book.instock:
                self.urls_marked_sold_out.append(book.url)
                continue
            books.append(book.model_dump(exclude_none=True))
        self.all_books = books
        self.last_crawl_watermark = watermark
        self.can_prune_catalog = authoritative
        self.logger.info(
            "%s: %d in-stock books from %d Shopify products",
            self.name,
            len(books),
            len(catalog),
        )
        return books


class MappedShopifyBookStore(ShopifyBookStore):
    """Keep the original store-specific metadata, eligibility and edition-price rules."""

    def _is_book_product(self, product):
        return True

    def _to_book(self, product):
        if not self._is_book_product(product):
            return None
        fields = self._product_core_info(product)
        return Book(**fields) if fields else None
