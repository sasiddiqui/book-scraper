import json
from scraper import AbstractBookScraper
from bs4 import BeautifulSoup
import re
from bs4 import SoupStrainer
from stores.currency import TO_USD


class Salafi(AbstractBookScraper):
    def __init__(self):
        super().__init__(
            "https://salafibookstore.com", "Salafi Books", convert_rate=TO_USD["GBP"]
        )
        self.batch_size = 4
        self.test_urls = [
            "https://salafibookstore.com/product/taleeq-ala-meemiyyah-ibn-al-qayyim/",
            "https://salafibookstore.com/product/the-book-of-manners/",
            "https://salafibookstore.com/product/muntaki-min-fataawa-fadheelah-al-shaykh-saalih-bin-fawzaan-bin-abdullah-al-fawzaan/",
        ]

        self.strainer = SoupStrainer(["meta", "nav", "h1", "bdi", "p", "button", "img"])

    def ignore_url(self, url):
        ig = [
            "?add-to-cart=",
            "#",
        ]
        return any(i in url for i in ig)

    def extract_book_info(self, soup: BeautifulSoup, url):
        book_info = {
            "url": url,
            "source": self.name,
        }

        # we only want the books not other stuff
        breadcrumb = (
            soup.find("nav", class_="woocommerce-breadcrumb").text.strip().lower()
        )
        if "books" not in breadcrumb:
            self.logger.info(f"Skipping {url} because it is not a book")
            return None

        try:
            book_info["title"] = (
                soup.find("meta", property="og:title")["content"]
                .strip("- Salafi Bookstore UK")
                .strip()
            )
        except AttributeError:
            self.logger.warning(f"Could not find title for {url}")
            return None

        try:
            # On sale items the first <bdi> is the struck-through original
            # price; the current price is inside <ins> (else the only <bdi>).
            price_box = soup.find("p", class_="price") or soup
            current = price_box.find("ins") or price_box
            price = current.find("bdi").text
            if price:
                book_info["price"] = float(price.replace("£", "").replace(",", ""))

        except (AttributeError, ValueError):
            self.logger.warning(f"Could not find price for {url}")
            return None

        try:
            # the 2th item always has the rigth image for some reason
            image = soup.find_all("meta", property="og:image")
            book_info["image"] = image[1]["content"]
        except AttributeError:
            self.logger.warning(f"Could not find image for {url}")

        try:
            stock = soup.find("p", class_="stock in-stock")
        except AttributeError:
            self.logger.warning(f"Could not find stock for {url}")

        book_info["instock"] = stock is not None

        try:
            author = soup.find(
                "th",
                class_="woocommerce-product-attributes-item__label",
                string=re.compile("Author"),
            )
            book_info["author"] = author.find_next("td").text.strip()
        except AttributeError:
            self.logger.info(f"Could not find author for {url}")

        try:
            publisher = soup.find(
                "th",
                class_="woocommerce-product-attributes-item__label",
                string=re.compile("Publisher"),
            )
            book_info["publisher"] = publisher.find_next("td").text.strip()
        except AttributeError:
            self.logger.info(f"Could not find publisher for {url}")

        return book_info

    def is_product_url(self, url):
        return url.startswith(self.base_url) and "/product/" in url
