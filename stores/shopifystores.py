# Bookstores on Shopify, read through the public /products.json endpoint.
# Currencies are fixed here (checked against each shop's /cart.js) so a run
# needs no extra request; ShopifyPublicScraper converts them to USD.
from stores.shopifypublicscraper import ShopifyPublicScraper


class TadabburBooks(ShopifyPublicScraper):
    # Pakistan (Lahore). Vendor is the author.
    def __init__(self):
        super().__init__(
            "https://tadabburbooks.com/",
            "Tadabbur Books",
            currency="PKR",
            include_product_types=["Arabic Book", "English Book", "Urdu Book", "Mushaf"],
            vendor_role="author",
            ignore_vendors=["Tadabbur Books"],
        )


class DarAlTaqwa(ShopifyPublicScraper):
    # UK (London).
    def __init__(self):
        super().__init__(
            "https://daraltaqwa.com/",
            "Dar al-Taqwa",
            currency="GBP",
            exclude_product_types=["Event"],
            exclude_collections=["gifts-1", "events"],
        )


class AlIhsanShop(ShopifyPublicScraper):
    # Australia. Vendor is the author for some books, otherwise the shop.
    def __init__(self):
        super().__init__(
            "https://al-ihsan.shop/",
            "Al-Ihsan Shop",
            currency="AUD",
            vendor_role="author",
            ignore_vendors=["Al-Ihsan Shop", "islamicbooks"],
        )


class FurqaanBookstore(ShopifyPublicScraper):
    # USA. Vendor is the publisher.
    def __init__(self):
        super().__init__(
            "https://furqaanbookstore.com/",
            "Furqaan Bookstore",
            currency="USD",
            exclude_product_types=["Gift Card"],
            vendor_role="publisher",
            ignore_vendors=["Furqaan Bookstore USA", "Furqaan Bookstore"],
        )


class DarAmmar(ShopifyPublicScraper):
    # Canada. Arabic books; vendor is the publisher.
    def __init__(self):
        super().__init__(
            "https://dar-ammar.com/",
            "Dar Ammar",
            currency="CAD",
            exclude_product_types=["Gift Card"],
            vendor_role="publisher",
        )


class HabibIslamicBookstore(ShopifyPublicScraper):
    # Canada. Also sells perfume, honey, jewelry; the "quran" collection
    # holds the book catalog.
    def __init__(self):
        super().__init__(
            "https://habibislamicbookstore.com/",
            "Habib Islamic Bookstore",
            currency="CAD",
            collections=["quran", "tafseer", "books-tawheed"],
        )


class RevertMuslimah(ShopifyPublicScraper):
    # UK. Books plus perfume and clothing.
    def __init__(self):
        super().__init__(
            "https://revertmuslimahonlinestore.com/",
            "Revert Muslimah Store",
            currency="GBP",
            exclude_product_types=["Clothing", "Sound Poster"],
            exclude_collections=[
                "perfumes",
                "islamic-lifestyle-products",
                "islamiclifestyleproducts",
                "mens-clothing",
                "womens-clothing",
                "gift",
            ],
            vendor_role="publisher",
            ignore_vendors=["RevertMuslimahOnlineStore"],
        )


class DarulKutub(ShopifyPublicScraper):
    # UK. Also sells clothing, fragrance, food; crawl the book collections.
    def __init__(self):
        super().__init__(
            "https://darulkutub.co.uk/",
            "Darul Kutub",
            currency="GBP",
            collections=[
                "islamic-books",
                "english-books",
                "arabic-books",
                "urdu-books",
                "darool-uloom-books",
                "madressa-syllabus-1",
            ],
        )


class BookFanar(ShopifyPublicScraper):
    # UAE. Large general Arabic bookstore; crawl its Islamic books collection.
    def __init__(self):
        super().__init__(
            "https://bookfanar.com/",
            "Book Fanar",
            currency="AED",
            collections=["islamic-books-en-islamic-books"],
        )


class DeenSquare(ShopifyPublicScraper):
    # UAE. Books plus gifts and cosmetics.
    def __init__(self):
        super().__init__(
            "https://www.deensquare.com/",
            "Deen Square",
            currency="AED",
            include_product_types=["Books", "Quran", "Children's Books", "Board Books"],
        )
