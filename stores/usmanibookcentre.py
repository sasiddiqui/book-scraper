# Usmani Book Centre (UK) - WooCommerce, public Store API, prices in GBP.
from stores.woostorescraper import WooStoreScraper

# Non-book top-level categories.
HEALTH_AND_BEAUTY = 459
GIFT_CARDS = 295
HAJJ_AND_UMRAH = 107
IHRAAM = 489


class UsmaniBookCentre(WooStoreScraper):
    def __init__(self):
        super().__init__(
            "Usmani Book Centre",
            "https://usmanibookcentre.com",
            convert_rate=None,
            exclude_category_ids=[HEALTH_AND_BEAUTY, GIFT_CARDS, HAJJ_AND_UMRAH, IHRAAM],
        )
