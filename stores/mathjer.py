# NOTE: not registered in main.py — mathjer.com became a parked domain (Dec 2026).
# Mathjer (India, Kerala) - WooCommerce, public Store API, prices in INR.
# Arabic books; titles are "<title> – <publisher>".
from stores.woostorescraper import WooStoreScraper


class Mathjer(WooStoreScraper):
    def __init__(self):
        super().__init__(
            "Mathjer",
            "https://mathjer.com",
            convert_rate=None,
        )

    def extract_book_info(self, product: dict) -> dict | None:
        book_info = super().extract_book_info(product)
        if book_info and " – " in book_info["title"]:
            title, publisher = book_info["title"].rsplit(" – ", 1)
            if title.strip() and publisher.strip():
                book_info["title"] = title.strip()
                book_info["publisher"] = publisher.strip()
        return book_info
