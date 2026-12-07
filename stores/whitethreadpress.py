import re
from html import unescape

from bs4 import BeautifulSoup

from scraper import ScraperError
from stores.shopifybooks import MappedShopifyBookStore

GBP_TO_USD = 1.33
AUTHOR_TITLE_RE = re.compile(r'title="Explore all books authored by ([^"]+)"')
PUBLISHER_TITLE_RE = re.compile(
    r'title="Bestselling Islamic Books Published by ([^"]+)"'
)
NON_AUTHOR_TAGS = {
    "Arbain Series",
    "Beliefs",
    "Biography - Seerah",
    "Bundles",
    "Contemporary",
    "Dar al Qurra",
    "E-Book",
    "eBook Format",
    "Hadiths",
    "Hardback",
    "Hardcover with Jacket",
    "History",
    "Law",
    "Prayer (Du'a)",
    "Qur'an",
    "Repentance",
    "Softcover",
    "Spirituality",
    "Travel",
    "Turath Publishing",
    "White Thread Press",
}


class WhiteThreadPress(MappedShopifyBookStore):
    token_env = "SHOPIFY_WHITETHREADPRESS_TOKEN"

    def __init__(self):
        super().__init__(
            "https://www.whitethreadpress.com/",
            "White Thread Press",
            convert_rate=1,
        )

    def is_product_url(self, url: str) -> bool:
        return "/products/" in url and not url.endswith(".json")

    def _strip_description(self, body_html: str | None) -> str | None:
        if not body_html:
            return None

        text = BeautifulSoup(body_html, "lxml").get_text(" ", strip=True)
        text = unescape(re.sub(r"\s+", " ", text)).strip()
        return text or None

    def _author_from_tags(self, tags: list[str] | None) -> str | None:
        if not tags:
            return None

        authors = [tag.strip() for tag in tags if tag.strip() not in NON_AUTHOR_TAGS]
        if not authors:
            return None

        return ", ".join(authors)

    def _extract_table_values(self, html: str, label: str) -> list[str]:
        soup = BeautifulSoup(html, "lxml")
        values: list[str] = []

        for row in soup.select("table tr"):
            header = row.find("th")
            cell = row.find("td")
            if not header or not cell:
                continue
            if header.get_text(strip=True).lower() != label.lower():
                continue

            links = cell.find_all("a")
            if links:
                values.extend(link.get_text(strip=True) for link in links if link.get_text(strip=True))
            else:
                text = cell.get_text(" ", strip=True)
                if text:
                    values.append(text)

        return values

    def _extract_author_from_html(self, html: str, tags: list[str] | None = None) -> str | None:
        match = AUTHOR_TITLE_RE.search(html)
        if match:
            return match.group(1).strip()

        table_authors = self._extract_table_values(html, "Book Authors")
        if table_authors:
            return ", ".join(table_authors)

        return self._author_from_tags(tags)

    def _extract_publisher_from_html(self, html: str, fallback: str | None) -> str | None:
        match = PUBLISHER_TITLE_RE.search(html)
        if match:
            return match.group(1).strip()

        table_publishers = self._extract_table_values(html, "Book Publishers")
        if table_publishers:
            return table_publishers[0]

        publisher_link = BeautifulSoup(html, "lxml").select_one(".productpagepublisher a")
        if publisher_link:
            text = publisher_link.get_text(" ", strip=True)
            if text.lower().startswith("publisher:"):
                text = text.split(":", 1)[1].strip()
            if text:
                return text

        return fallback

    def _product_core_info(self, product: dict) -> dict | None:
        variants = product.get("variants") or []
        if not variants:
            return None

        available_variants = [variant for variant in variants if variant.get("available")]
        variant = available_variants[0] if available_variants else variants[0]

        currency = variant.get("currency_code", "USD")
        if currency not in {"USD", "GBP"}:
            raise ScraperError(f"{self.name}: unsupported catalog currency {currency!r}")
        try:
            price = float(variant["price"])
            if currency == "GBP":
                price = round(price * GBP_TO_USD, 2)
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
            "instock": any(variant.get("available") for variant in variants),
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
