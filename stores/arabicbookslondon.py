# Arabic Books London (UK) - old WooCommerce without the Store API; product
# pages carry Product JSON-LD (GBP).
from stores.sitemapldscraper import SitemapLdScraper


class ArabicBooksLondon(SitemapLdScraper):
    def __init__(self):
        super().__init__(
            "https://arabicbookslondon.com/",
            "Arabic Books London",
            sitemap_urls=["https://arabicbookslondon.com/product-sitemap.xml"],
            product_url_re=r"/books/[^/]+/?$",
            default_currency="GBP",
        )
