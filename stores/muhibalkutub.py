# Muhib al-Kutub (Egypt) - WooCommerce, public Store API, prices in EGP.
# Some listings have no price (0); the base scraper skips them.
from stores.woostorescraper import WooStoreScraper


class MuhibAlKutub(WooStoreScraper):
    def __init__(self):
        super().__init__(
            "Muhib al-Kutub",
            "https://muhibalkutub.com",
            convert_rate=None,
        )
