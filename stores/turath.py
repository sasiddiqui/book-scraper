import re
from html import unescape

from bs4 import BeautifulSoup

from scraper import ScraperError
from stores.shopifybooks import MappedShopifyBookStore

GBP_TO_USD = 1.33
AUTHOR_TITLE_RES = (
    re.compile(r'title="View all books authored by ([^"]+)"'),
    re.compile(r'title="View all books translated by ([^"]+)"'),
    re.compile(r'title="View all books compiled by ([^"]+)"'),
    re.compile(r'title="View all books edited by ([^"]+)"'),
)
PUBLISHER_TITLE_RE = re.compile(r'title="View all Books Published by ([^"]+)"')
EXCLUDED_PRODUCT_TYPES = {"On-Demand Course"}
CATEGORY_TAGS = {
    "Softcover",
    "E-Book",
    "eBook Format",
    "Hardback",
    "Paperback",
    "Spiral Book",
    "Turath Publishing",
    "White Thread Press",
    "Ibn Daud Books",
    "Bundles",
    "Qur'an-Bundle",
    "Du'a-Book-Bundle",
    "Gift Edition",
    "Contemporary",
    "Spirituality",
    "Hadiths",
    "History",
    "Beliefs",
    "Law",
    "Prayer (Du'a)",
    "Qur'an",
    "Arbain Series",
    "Biography - Seerah",
    "Fiqh",
    "Tafsir",
    "Seerah",
    "Ramadan",
    "New Arrival",
    "Sale",
    "Featured",
    "Print Books",
    "Children",
    "Bundle",
    "Courses",
    "Travel",
    "Earliest Sirah",
    "Historiography",
    "Islamic History",
    "Life of the Prophet",
    "Maghazi",
    "Seerah Book",
    "Huma Press",
    "Jāmiʿ at-Tirmidhī Series",
    "Mufti Muhammad Taqi Usmani Hadiths",
    "Global Bookshelves",
}


class TurathPublishing(MappedShopifyBookStore):
    token_env = "SHOPIFY_TURATH_TOKEN"

    def __init__(self):
        super().__init__(
            "https://turath.co.uk/",
            "Turath Publishing",
            convert_rate=1,
        )

    def is_product_url(self, url: str) -> bool:
        return "/products/" in url and not url.endswith(".json")

    def _is_book_product(self, product: dict) -> bool:
        return product.get("product_type") not in EXCLUDED_PRODUCT_TYPES

    def _strip_description(self, body_html: str | None) -> str | None:
        if not body_html:
            return None

        text = BeautifulSoup(body_html, "lxml").get_text(" ", strip=True)
        text = unescape(re.sub(r"\s+", " ", text)).strip()
        return text or None

    def _author_from_tags(self, tags: list[str] | None) -> str | None:
        for tag in tags or []:
            if tag in CATEGORY_TAGS:
                continue
            if tag.endswith(" Series") or tag.endswith("-Bundle"):
                continue
            return tag
        return None

    def _extract_author_from_html(
        self, html: str, tags: list[str] | None = None
    ) -> str | None:
        for pattern in AUTHOR_TITLE_RES:
            match = pattern.search(html)
            if match:
                return match.group(1).strip()
        return self._author_from_tags(tags)

    def _extract_publisher_from_html(self, html: str, fallback: str | None) -> str | None:
        match = PUBLISHER_TITLE_RE.search(html)
        if match:
            return match.group(1).strip()
        return fallback

    def _product_core_info(self, product: dict) -> dict | None:
        variants = product.get("variants") or []
        if not variants:
            return None

        prices: list[float] = []
        for variant in variants:
            currency = variant.get("currency_code", "USD")
            if currency not in {"USD", "GBP"}:
                raise ScraperError(f"{self.name}: unsupported catalog currency {currency!r}")
            try:
                price = float(variant["price"])
                prices.append(round(price * GBP_TO_USD, 2) if currency == "GBP" else price)
            except (KeyError, TypeError, ValueError):
                continue
        if not prices:
            return None
        price = min(prices)

        images = product.get("images") or []
        image = images[0]["src"] if images else None
        handle = product.get("handle")
        if not handle:
            return None

        return {
            "url": f"{self.base_url}products/{handle}",
            "source": self.name,
            "title": product["title"],
            "price": price,
            "instock": any(v.get("available") for v in variants),
            "author": product.get("author") or self._extract_author_from_html(
                product.get("body_html") or "", product.get("tags")
            ),
            "publisher": product.get("publisher") or self._extract_publisher_from_html(
                product.get("body_html") or "", product.get("vendor") or None
            ),
            "description": self._strip_description(product.get("body_html")),
            "image": image,
        }

    def extract_book_info(self, soup: BeautifulSoup, url: str) -> dict | None:
        html = str(soup)
        book_info = {
            "url": url,
            "source": self.name,
        }

        title_tag = soup.find("meta", property="og:title")
        if title_tag and title_tag.get("content"):
            book_info["title"] = unescape(title_tag["content"]).strip()
        else:
            return None

        author = self._extract_author_from_html(html)
        if author:
            book_info["author"] = author

        publisher = self._extract_publisher_from_html(html, None)
        if publisher:
            book_info["publisher"] = publisher

        return book_info
