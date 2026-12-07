from stores.shopifybooks import ShopifyBookStore


class Buraq(ShopifyBookStore):
    token_env = "SHOPIFY_BURAQ_TOKEN"

    def __init__(self):
        super().__init__("https://buraqbooks.com", "Buraq Books")
