# scraper for woo store API based websites (public, no auth)

import html
import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

import requests

from scraper import ScraperError, check_storefront_open
from stores.currency import to_usd

logger = logging.getLogger("scraper")


class WooStoreScraper:
    PER_PAGE = 100

    def __init__(
        self,
        name: str,
        base_url: str,
        category_ids: list[int] | None = None,
        convert_rate: float | None = 1,
        page_delay: float = 0.1,
        exclude_category_ids: list[int] | None = None,
        author_parent_id: int | None = None,
        publisher_parent_id: int | None = None,
    ):
        """
        category_ids: only keep products in these categories (or their children).
        convert_rate: multiply prices by this; None converts from the currency the
            Store API reports, using stores.currency.
        exclude_category_ids: drop products in these categories (or their children).
        author_parent_id / publisher_parent_id: stores that file books under an
            "Authors" / "Publishers" category tree; a product's child category
            under that parent becomes its author / publisher.
        """
        self.base_url = base_url.rstrip("/")
        self.name = name
        self.category_ids = category_ids
        self.exclude_category_ids = exclude_category_ids
        self.author_parent_id = author_parent_id
        self.publisher_parent_id = publisher_parent_id
        self.convert_rate = convert_rate
        self.page_delay = page_delay
        self.store_api = f"{self.base_url}/wp-json/wc/store/v1"
        # Some hosts (e.g. mod_security) reject the default python-requests agent.
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "application/json",
        }
        self._allowed_category_ids: set[int] | None = None
        self._excluded_category_ids: set[int] | None = None
        self._all_categories: list[dict] | None = None
        self._category_by_id: dict[int, dict] | None = None

    def _load_categories(self) -> list[dict]:
        if self._all_categories is not None:
            return self._all_categories

        all_categories: list[dict] = []
        page = 1

        while True:
            response = requests.get(
                f"{self.store_api}/products/categories",
                params={"per_page": self.PER_PAGE, "page": page},
                headers=self.headers,
                timeout=60,
            )
            if response.status_code != 200:
                raise ScraperError(
                    f"{self.name} scraper - Failed to load product categories. "
                    f"Status code: {response.status_code}"
                )

            batch = response.json()
            if not batch:
                break

            all_categories.extend(batch)
            total_pages = int(response.headers.get("X-WP-TotalPages", page))
            if page >= total_pages:
                break
            page += 1

        self._all_categories = all_categories
        return all_categories

    def _with_descendants(self, root_ids: list[int]) -> set[int]:
        found = set(root_ids)
        categories = self._load_categories()
        changed = True
        while changed:
            changed = False
            for category in categories:
                cat_id = category.get("id")
                parent_id = category.get("parent")
                if cat_id not in found and parent_id in found:
                    found.add(cat_id)
                    changed = True
        return found

    def _get_allowed_category_ids(self) -> set[int]:
        if self._allowed_category_ids is None:
            self._allowed_category_ids = (
                self._with_descendants(self.category_ids) if self.category_ids else set()
            )
        return self._allowed_category_ids

    def _get_excluded_category_ids(self) -> set[int]:
        if self._excluded_category_ids is None:
            self._excluded_category_ids = (
                self._with_descendants(self.exclude_category_ids)
                if self.exclude_category_ids
                else set()
            )
        return self._excluded_category_ids

    def test_base_url(self):
        response = requests.get(
            f"{self.store_api}/products",
            params={"per_page": 1},
            headers=self.headers,
            timeout=30,
        )
        if response.status_code == 200:
            check_storefront_open(self.base_url, self.name, self.headers)
            return True
        raise ScraperError(
            f"{self.name} scraper - Failed to reach {self.base_url}. "
            f"Status code: {response.status_code}. Skipping scraper..."
        )

    def _minor_to_major(self, amount: str | int, minor_unit: int) -> float:
        return int(amount) / (10 ** minor_unit)

    def _product_price(self, product: dict) -> float | None:
        prices = product.get("prices") or {}
        minor_unit = prices.get("currency_minor_unit", 2)

        if product.get("on_sale") and prices.get("sale_price"):
            raw = prices["sale_price"]
        else:
            raw = prices.get("price")

        if raw is None:
            return None

        price = self._minor_to_major(raw, minor_unit)
        if self.convert_rate is None:
            return to_usd(price, prices.get("currency_code"))
        return price * self.convert_rate

    def is_target_product(self, product: dict) -> bool:
        category_ids = {c.get("id") for c in product.get("categories", [])}

        if self.exclude_category_ids and category_ids & self._get_excluded_category_ids():
            return False

        if not self.category_ids:
            return True
        return bool(category_ids & self._get_allowed_category_ids())

    def _category_child_names(self, product: dict, parent_id: int | None) -> str | None:
        if parent_id is None:
            return None
        if self._category_by_id is None:
            self._category_by_id = {c.get("id"): c for c in self._load_categories()}
        names = []
        for category in product.get("categories", []):
            # Store API product categories carry no parent; look it up.
            full = self._category_by_id.get(category.get("id"))
            if full and full.get("parent") == parent_id:
                name = html.unescape(full.get("name") or "").strip()
                if name and name not in names:
                    names.append(name)
        return ", ".join(names) or None

    def extract_book_info(self, product: dict) -> dict | None:
        price = self._product_price(product)
        if not price or price <= 0:
            # Missing or zero price: unpriced placeholder / "contact us" listing.
            logger.warning(f"Could not find price for {product.get('permalink')}")
            return None

        images = product.get("images") or []
        book_info = {
            "source": self.name,
            "url": product["permalink"],
            "title": html.unescape(product["name"]).strip(),
            "instock": product.get("is_in_stock", False),
            "price": price,
            "image": images[0]["src"] if images else None,
        }
        author = self._category_child_names(product, self.author_parent_id)
        if author:
            book_info["author"] = author
        publisher = self._category_child_names(product, self.publisher_parent_id)
        if publisher:
            book_info["publisher"] = publisher
        return book_info

    def _fetch_store_product(self, product_id: int) -> dict | None:
        response = requests.get(
            f"{self.store_api}/products/{product_id}",
            headers=self.headers,
            timeout=30,
        )
        if response.status_code == 200:
            return response.json()
        logger.warning(
            f"Failed to fetch product {product_id}. Status code: {response.status_code}"
        )
        return None

    def _fetch_all_products(self) -> list[dict]:
        if not self.category_ids:
            return self._fetch_products_in(None)
        # One Store API listing per root category (it includes subcategories),
        # de-duplicated, so large stores aren't paged through in full.
        by_id: dict = {}
        for category_id in self.category_ids:
            for product in self._fetch_products_in(category_id):
                by_id.setdefault(product.get("id"), product)
        return list(by_id.values())

    def _fetch_products_in(self, category_id: int | None) -> list[dict]:
        products: list[dict] = []
        page = 1

        while True:
            params: dict = {"per_page": self.PER_PAGE, "page": page}
            if category_id is not None:
                params["category"] = category_id

            response = requests.get(
                f"{self.store_api}/products",
                params=params,
                headers=self.headers,
                timeout=60,
            )
            if response.status_code != 200:
                raise ScraperError(
                    f"{self.name} scraper - Store API failed on page {page}. "
                    f"Status code: {response.status_code}"
                )

            batch = response.json()
            if not batch:
                logger.info("No more products found")
                break

            logger.info(f"Found {len(batch)} products on page {page}")
            products.extend(batch)

            total_pages = int(response.headers.get("X-WP-TotalPages", page))
            if page >= total_pages:
                break

            page += 1
            if self.page_delay:
                time.sleep(self.page_delay)

        return products

    def _fetch_modified_products(self, since: datetime) -> list[dict]:
        product_ids: list[int] = []
        page = 1

        if since.tzinfo is not None:
            since = since.replace(tzinfo=None)

        while True:
            params: dict = {
                "per_page": self.PER_PAGE,
                "page": page,
                "modified_after": since.isoformat(),
                "status": "publish",
            }
            response = requests.get(
                f"{self.base_url}/wp-json/wp/v2/product",
                params=params,
                headers=self.headers,
                timeout=60,
            )
            if response.status_code != 200:
                logger.warning(
                    f"{self.name} scraper - WP REST failed on page {page} "
                    f"(status {response.status_code}); falling back to full Store API crawl"
                )
                return self._fetch_all_products()

            batch = response.json()
            if not batch:
                break

            logger.info(f"Found {len(batch)} modified products on WP REST page {page}")
            product_ids.extend(item["id"] for item in batch)

            total_pages = int(response.headers.get("X-WP-TotalPages", page))
            if page >= total_pages:
                break

            page += 1
            if self.page_delay:
                time.sleep(self.page_delay)

        if not product_ids:
            return []

        products: list[dict] = []
        with ThreadPoolExecutor(max_workers=10) as executor:
            futures = {
                executor.submit(self._fetch_store_product, product_id): product_id
                for product_id in product_ids
            }
            for future in as_completed(futures):
                store_product = future.result()
                if store_product and self.is_target_product(store_product):
                    products.append(store_product)

        return products

    async def crawl_product_pages(self, last_crawl_success=None):
        self.test_base_url()
        if self.category_ids:
            self._get_allowed_category_ids()
        if self.exclude_category_ids:
            self._get_excluded_category_ids()

        if last_crawl_success:
            logger.info(f"Fetching products modified since {last_crawl_success}")
            products = self._fetch_modified_products(last_crawl_success)
        else:
            products = self._fetch_all_products()

        books = []
        for product in products:
            if not self.is_target_product(product):
                continue
            book_info = self.extract_book_info(product)
            if book_info is not None:
                books.append(book_info)
        return books
