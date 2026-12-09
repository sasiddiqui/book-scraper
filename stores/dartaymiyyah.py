# Dar Taymiyyah (UK) - WooCommerce, public Store API, prices in GBP.
# Books are filed under "Authors" and "Publishers" category trees, which give
# author and publisher.
from stores.woostorescraper import WooStoreScraper

PUBLISHERS_CATEGORY = 158
AUTHORS_CATEGORY = 160


class DarTaymiyyah(WooStoreScraper):
    def __init__(self):
        super().__init__(
            "Dar Taymiyyah",
            "https://dartaymiyyah.co.uk",
            convert_rate=None,
            author_parent_id=AUTHORS_CATEGORY,
            publisher_parent_id=PUBLISHERS_CATEGORY,
        )

    def extract_book_info(self, product: dict) -> dict | None:
        book_info = super().extract_book_info(product)
        # Arabic titles are usually "<title> | <author>".
        if book_info and " | " in book_info["title"]:
            title, author = (part.strip() for part in book_info["title"].rsplit(" | ", 1))
            if title and author:
                book_info["title"] = title
                book_info.setdefault("author", author)
        return book_info
