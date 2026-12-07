from stores.shopifybooks import ShopifyBookStore


class JquBookstore(ShopifyBookStore):
    token_env = "SHOPIFY_JQUBOOKSTORE_TOKEN"

    def __init__(self):
        super().__init__("https://jqubookstore.com/", "JQU Bookstore")

    def _is_book(self, product: dict, url: str) -> bool:
        return "file" not in url
