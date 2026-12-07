import re
from html import unescape
from urllib.parse import unquote

from bs4 import BeautifulSoup

from scraper import ScraperError
from stores.shopifybooks import MappedShopifyBookStore

BOOK_PRODUCT_TYPES = {
    "Book",
    "Hardcover",
    "Quality Paper",
    "Children's Book",
    "Paperback",
    "Softcover",
}
AUTHOR_FILTER_RE = re.compile(r'filter\.p\.m\.custom\.author=([^"&]+)')
PUBLISHER_FILTER_RE = re.compile(r'filter\.p\.m\.custom\.publisher=([^"&]+)')
OG_TITLE_RE = re.compile(r'<meta property="og:title" content="([^"]+)"')
ABOUT_AUTHOR_NAME_RE = re.compile(
    r"^(.+?)\s+(?:was|is|graduated|has published|has written|has)\b",
    re.I,
)


class MeccaBooks(MappedShopifyBookStore):
    token_env = "SHOPIFY_MECCABOOKS_TOKEN"
    tag_fallback_collections = ("books",)

    def __init__(self):
        super().__init__(
            "https://www.meccabooks.com/",
            "Mecca Books",
            convert_rate=1,
        )

    def is_product_url(self, url: str) -> bool:
        return "/products/" in url and not url.endswith(".json")

    def _is_book_product(self, product: dict) -> bool:
        if product.get("product_type") in BOOK_PRODUCT_TYPES:
            return True
        tags = product.get("tags")
        if tags is None:
            return product["in_filter_collection"]
        return any(tag.startswith("cat:books") for tag in tags)

    def _strip_description(self, body_html: str | None) -> str | None:
        if not body_html:
            return None

        about_match = re.search(r"About The Author", body_html, re.I)
        if about_match:
            body_html = body_html[: about_match.start()]

        text = BeautifulSoup(body_html, "lxml").get_text(" ", strip=True)
        text = unescape(re.sub(r"\s+", " ", text)).strip()
        return text or None

    def _author_from_body_html(self, body_html: str | None) -> str | None:
        if not body_html:
            return None

        match = re.search(r"About The Author", body_html, re.I)
        if not match:
            return None

        snippet = body_html[match.end() : match.end() + 800]
        text = BeautifulSoup(snippet, "lxml").get_text(" ", strip=True)
        text = unescape(re.sub(r"\s+", " ", text)).strip()
        if not text:
            return None

        name_match = ABOUT_AUTHOR_NAME_RE.match(text)
        if not name_match:
            return None

        author = name_match.group(1).strip(" .,-")
        return author or None

    def _extract_author_from_html(
        self, html: str, body_html: str | None = None
    ) -> str | None:
        match = AUTHOR_FILTER_RE.search(html)
        if match:
            return unquote(match.group(1)).strip()

        og_match = OG_TITLE_RE.search(html)
        if og_match:
            title = unescape(og_match.group(1)).strip()
            if " by " in title:
                return title.rsplit(" by ", 1)[1].strip()

        return self._author_from_body_html(body_html)

    def _extract_publisher_from_html(self, html: str, fallback: str | None) -> str | None:
        match = PUBLISHER_FILTER_RE.search(html)
        if match:
            return unquote(match.group(1)).strip()
        return fallback

    def _product_core_info(self, product: dict) -> dict | None:
        variants = product.get("variants") or []
        if not variants:
            return None

        available = [v for v in variants if v.get("available")]
        variant = available[0] if available else variants[0]
        if variant.get("currency_code", "USD") != "USD":
            raise ScraperError(f"{self.name}: expected a USD catalog price")
        try:
            price = float(variant["price"])
        except (KeyError, TypeError, ValueError):
            return None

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
            "instock": bool(available),
            "author": product.get("author")
            or self._author_from_body_html(product.get("body_html")),
            "publisher": product.get("publisher") or product.get("vendor") or None,
            "description": self._strip_description(product.get("body_html")),
            "image": image,
        }

    def extract_book_info(self, soup: BeautifulSoup, url: str) -> dict | None:
        html = str(soup)
        body_html = None
        about = soup.find(string=re.compile(r"About The Book", re.I))
        if about:
            body_html = html

        book_info = {
            "url": url,
            "source": self.name,
        }

        title_tag = soup.find("meta", property="og:title")
        if title_tag and title_tag.get("content"):
            title = unescape(title_tag["content"]).strip()
            if " by " in title:
                book_info["author"] = title.rsplit(" by ", 1)[1].strip()
                title = title.rsplit(" by ", 1)[0].strip()
            book_info["title"] = title
        else:
            return None

        author = self._extract_author_from_html(html, body_html)
        if author:
            book_info["author"] = author

        publisher = self._extract_publisher_from_html(html, None)
        if publisher:
            book_info["publisher"] = publisher

        return book_info
