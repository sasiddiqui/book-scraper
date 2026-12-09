import os
from stores.wooscraper import WooScraper
from stores.currency import TO_USD


class DarAlMuttaqin(WooScraper):
    def __init__(self):
        super().__init__(
            "Dar Al-Muttaqin",
            "https://almuttaqin.co.uk",
            os.getenv("MUTTAQIN_CK"),
            os.getenv("MUTTAQIN_CS"),
        )
        self.convert_rate = TO_USD["GBP"]

    def extract_book_info(self, product: dict) -> dict | None:
        book_info = super().extract_book_info(product)
        if book_info is None:
            return None
        author = None
        publisher = None
        for attribute in product["attributes"]:
            if attribute["name"] == "المؤلف":
                author = attribute["options"][0]
            if attribute["name"] == "الناشر":
                publisher = attribute["options"][0]

        try:
            book_info["price"] = round(float(book_info["price"]) * self.convert_rate, 2)
        except (TypeError, ValueError):
            return None  # no price (e.g. variable product without a base price)

        book_info["author"] = author
        book_info["publisher"] = publisher
        book_info["description"] = product["description"]

        return book_info
