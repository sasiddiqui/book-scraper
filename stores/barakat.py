# Barakat Bookshop (UK) - WooCommerce, public Store API, prices in GBP.
# Arabic books only; every category is a book subject.
from stores.woostorescraper import WooStoreScraper


class BarakatBookshop(WooStoreScraper):
    def __init__(self):
        super().__init__(
            "Barakat Bookshop",
            "https://barakatbookshop.com",
            convert_rate=None,
        )
