import re

from stores.shopifybooks import ShopifyBookStore
from stores.shopifycatalog import shopify_unit_price


NON_BOOK_SUBSTRINGS = (
    "contribution",
    "prayer rug",
    "azan clock",
    "tisbah",
    "flags:",
    "posters",
    "prints",
    "wall art",
    "world and regional map",
    "flash cards-puzzles-games-toys",
    "kids charts - poster",
    "kids charts - pp",
)
MEDIA_ONLY = ("dvds | cds | ebooks", "quran recitations", "audio & visual for kids")


class JarirBooks(ShopifyBookStore):
    token_env = "SHOPIFY_JARIRBOOKS_TOKEN"
    vendor_is_publisher = True

    def __init__(self):
        super().__init__("https://jarirbooksusa.com/", "Jarir Books USA")

    def is_legacy_catalog_url(self, url: str) -> bool:
        """Pre-Shopify HTML product pages replaced by /products/{handle} URLs."""
        if not url or "/products/" in url:
            return False
        return url.startswith("https://jarirbooksusa.com/") or url.startswith(
            "http://jarirbooksusa.com/"
        )

    def _is_book(self, product: dict, url: str) -> bool:
        title = (product.get("title") or "").lower()
        categories = [product.get("product_type") or "", *(product.get("tags") or [])]
        text = " ".join([title, *categories]).lower()
        if any(term in text for term in NON_BOOK_SUBSTRINGS):
            return False
        if any(category.lstrip().startswith(">") for category in categories):
            return False
        if any(term in text for term in MEDIA_ONLY):
            return "book" in title or bool(
                re.search(r"\bpages\s*:", product.get("body_html") or "", re.I)
            )
        return True

    def _book_from_product_js(self, data: dict, page_url: str) -> dict | None:
        """Parse a saved product.js payload; the crawler never requests these."""
        if not (data.get("title") or "").strip():
            return None
        variants = []
        for variant in data.get("variants") or []:
            price = shopify_unit_price(variant.get("price"))
            if price is None:
                return None
            variants.append(
                {
                    "price": str(price),
                    "currency_code": "USD",
                    "available": variant.get("available", data.get("available", False)),
                }
            )
        image = data.get("featured_image")
        book = self._to_book(
            {
                **data,
                "online_store_url": page_url,
                "product_type": data.get("type"),
                "body_html": data.get("description"),
                "tags": None,
                "images": [image if isinstance(image, dict) else {"src": image}],
                "variants": variants,
            }
        )
        return book.model_dump(exclude_none=True) if book is not None else None
