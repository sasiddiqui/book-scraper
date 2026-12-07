from stores.shopifybooks import ShopifyBookStore


class AbuHanifah(ShopifyBookStore):
    token_env = "SHOPIFY_ABUHANIFAH_TOKEN"

    def __init__(self):
        super().__init__("https://abuhanifahbooks.co.uk/", "Maktabah Abu Hanifah")
