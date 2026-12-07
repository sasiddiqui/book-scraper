import re
from html import unescape

from bs4 import BeautifulSoup

from scraper import ScraperError
from stores.shopifybooks import MappedShopifyBookStore

# Frontend stores USD and displays GBP at 0.75.
GBP_TO_USD = 1.33
DETAIL_LABELS = {"author": "author", "publisher": "publisher"}


class Kunuz(MappedShopifyBookStore):
    token_env = "SHOPIFY_KUNUZ_TOKEN"

    def __init__(self):
        super().__init__(
            "https://alkunuz.co.uk/",
            "Kunuz",
            convert_rate=GBP_TO_USD,
        )

    def is_product_url(self, url: str) -> bool:
        return "/products/" in url and not url.endswith(".json")

    def _strip_description(self, body_html: str | None) -> str | None:
        if not body_html:
            return None
        text = BeautifulSoup(body_html, "lxml").get_text(" ", strip=True)
        text = unescape(re.sub(r"\s+", " ", text)).strip()
        return text or None

    def _details(self, html: str) -> dict[str, str]:
        soup = BeautifulSoup(html, "lxml")
        details: dict[str, str] = {}
        for block in soup.select(".alkunuz-detail"):
            label = block.find("span")
            value = block.find("strong")
            if not label or not value:
                continue
            key = DETAIL_LABELS.get(label.get_text(strip=True).casefold())
            text = " ".join(value.get_text(" ", strip=True).split())
            if key and text:
                details[key] = text
        return details

    def _product_info(self, product: dict, details: dict | None = None) -> dict | None:
        title = (product.get("title") or "").strip()
        handle = (product.get("handle") or "").strip()
        if not title or not handle:
            return None

        variants = product.get("variants") or []
        if not variants:
            return None
        available = [variant for variant in variants if variant.get("available")]
        variant = available[0] if available else variants[0]
        currency = variant.get("currency_code", "GBP")
        if currency not in {"USD", "GBP"}:
            raise ScraperError(f"Kunuz: unsupported catalog currency {currency!r}")
        try:
            rate = self.convert_rate if currency == "GBP" else 1
            price = round(float(variant["price"]) * rate, 2)
        except (KeyError, TypeError, ValueError):
            return None

        images = product.get("images") or []
        image = images[0].get("src") if images else None
        if isinstance(image, str) and image.startswith("//"):
            image = "https:" + image

        book_info = {
            "url": f"{self.base_url}products/{handle}",
            "source": self.name,
            "title": title,
            "price": price,
            "instock": bool(available),
        }
        description = self._strip_description(product.get("body_html"))
        if description:
            book_info["description"] = description
        if image:
            book_info["image"] = image

        if details is None:
            body = product.get("body_html") or ""
            details = self._details(body) if "alkunuz-detail" in body else {}
        author = product.get("author") or details.get("author")
        publisher = (
            product.get("publisher")
            or details.get("publisher")
            or (product.get("vendor") or "").strip()
        )
        if author:
            book_info["author"] = author
        if publisher:
            book_info["publisher"] = publisher
        return book_info

    def extract_book_info(self, soup: BeautifulSoup, url: str) -> dict | None:
        title_tag = soup.find("meta", property="og:title")
        if not title_tag or not title_tag.get("content"):
            return None
        book_info = {
            "url": url,
            "source": self.name,
            "title": unescape(title_tag["content"]).strip(),
        }
        details = self._details(str(soup))
        if details.get("author"):
            book_info["author"] = details["author"]
        if details.get("publisher"):
            book_info["publisher"] = details["publisher"]
        return book_info

    def _product_core_info(self, product):
        return self._product_info(product)
