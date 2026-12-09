# Idara Isha'at-e-Diniyat (India, Delhi) - WooCommerce, public Store API, USD.
# Deobandi publisher; Urdu, Arabic, English and Hindi books.
from stores.woostorescraper import WooStoreScraper

ISLAMIC_BOOKS = 19
HOLY_QURAN = 18


class Idara(WooStoreScraper):
    def __init__(self):
        super().__init__(
            "Idara Isha'at-e-Diniyat",
            "https://idara.com",
            category_ids=[ISLAMIC_BOOKS, HOLY_QURAN],
            convert_rate=None,
        )
