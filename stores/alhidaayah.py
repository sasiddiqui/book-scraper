from stores.shopifybooks import ShopifyBookStore


class AlHidayaah(ShopifyBookStore):
    token_env = "SHOPIFY_ALHIDAAYAH_TOKEN"

    def __init__(self):
        super().__init__("https://www.al-hidaayah.co.uk/", "Al-Hidayaah")
