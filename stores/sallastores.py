# Saudi bookstores on Salla. Salla product URLs end in /p<id> (or a short code)
# and the pages carry Product JSON-LD. Salla shows prices in the visitor's
# currency, which the JSON-LD names.
import re

from stores.sitemapldscraper import SitemapLdScraper as _SitemapLdScraper


class SitemapLdScraper(_SitemapLdScraper):
    """Salla answers bursts with 429 (6 parallel requests: 24 of 30 refused);
    2 at a time with a 1s pause is accepted. First crawls are slow, later ones
    only fetch pages whose sitemap lastmod changed."""

    def __init__(self, *args, **kwargs):
        kwargs.setdefault("batch_size", 2)
        kwargs.setdefault("batch_delay", 1.0)
        super().__init__(*args, **kwargs)

    # Gift vouchers ("قسيمة شرائية بقيمة 250 ريال") are listed like products.
    _VOUCHER_RE = re.compile(r"قسيمة|بطاقة هدي|بطاقة إهداء|gift ?card|voucher", re.IGNORECASE)

    def is_book(self, product: dict, url: str, page_html: str) -> bool:
        return not self._VOUCHER_RE.search(str(product.get("name") or ""))


class Suotuor(SitemapLdScraper):
    def __init__(self):
        super().__init__(
            "https://suotuor.com/",
            "Suotuor",
            # Every product is listed once per language; keep Arabic only.
            sitemap_urls=["https://suotuor.com/sitemap.xml"],
            product_url_re=r"/ar/.+/p\d+$",
            default_currency="SAR",
        )


class AlRawy(SitemapLdScraper):
    def __init__(self):
        super().__init__(
            "https://alrawybookstore.com/",
            "Al-Rawy Bookstore",
            sitemap_urls=["https://alrawybookstore.com/sitemap.xml"],
            product_url_re=r"/ar/(?:.+/p\d+|[A-Za-z0-9]{6})$",
            default_currency="SAR",
        )


class Bookshelvess(SitemapLdScraper):
    def __init__(self):
        super().__init__(
            "https://bookshelvess.com/",
            "Bookshelvess",
            sitemap_urls=["https://bookshelvess.com/sitemap.xml"],
            product_url_re=r"/p\d+$",
            default_currency="SAR",
        )


class AlKutubiyeen(SitemapLdScraper):
    def __init__(self):
        super().__init__(
            "https://alkutubiyeen.net/",
            "Al-Kutubiyeen",
            sitemap_urls=["https://alkutubiyeen.net/sitemap.xml"],
            product_url_re=r"/p\d+-",
            exclude_url_re=r"/p\d+-كفن",  # also sells burial shrouds
            default_currency="SAR",
        )


class DarAlMinhaj(SitemapLdScraper):
    # Dar al-Minhaj (Jeddah), the publisher's own store.
    def __init__(self):
        super().__init__(
            "https://alminhaj.com/",
            "Dar al-Minhaj",
            sitemap_urls=["https://alminhaj.com/sitemap-2.xml"],
            product_url_re=r"alminhaj\.com/[A-Za-z0-9]{6,8}$",
            default_currency="SAR",
            # Still 429s at 2 parallel / 1s; one at a time is accepted.
            batch_size=1,
            batch_delay=1.5,
        )


class DarAlHadarah(SitemapLdScraper):
    # Dar al-Hadarah (Riyadh), publisher and distributor.
    def __init__(self):
        super().__init__(
            "https://daralhadarah.net/",
            "Dar al-Hadarah",
            sitemap_urls=["https://daralhadarah.net/sitemap.xml"],
            product_url_re=r"/ar/.+/p\d+$",
            default_currency="SAR",
        )
