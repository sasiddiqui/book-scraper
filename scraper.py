from pydantic import ValidationError
from abc import ABC, abstractmethod

import re
import requests
from book import Book
import json
import time
from bs4 import BeautifulSoup, SoupStrainer
import csv
from urllib.parse import urlparse, urljoin
import logging
import datetime
import pickle


class ScraperError(Exception):
    pass


def img_src(img) -> str | None:
    """Real image URL of an <img>: lazy-load themes put a data: SVG placeholder
    in src and the real URL in data-src / data-lazy-src / data-large_image."""
    if img is None:
        return None
    for attr in ("data-large_image", "data-src", "data-lazy-src", "src"):
        value = (img.get(attr) or "").strip()
        if value and not value.startswith("data:"):
            return value
    return None


class StorefrontClosedError(ScraperError):
    """The store's site is in maintenance or password mode, or redirects off-domain.
    Bot-check pages are not closed: the block is on us, not the store."""


# <title> of a storefront that is closed rather than selling: a WordPress
# maintenance plugin, a "coming soon" page, a Shopify password page.
# Bot-check interstitials ("Verifying your connection", "Just a moment") are NOT
# here: they block this scraper's IP, not the shop, so they must not hide books.
CLOSED_STOREFRONT_RE = re.compile(
    r"maint\w*n[ae]nce|coming soon|under construction|opening soon|"
    r"enter (?:store )?using password",
    re.IGNORECASE,
)
_TITLE_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)


def closed_storefront_reason(page_html: str) -> str | None:
    """The page's title when it is a maintenance or password page."""
    match = _TITLE_RE.search(page_html or "")
    if not match:
        return None
    title = " ".join(match.group(1).split())
    return title if CLOSED_STOREFRONT_RE.search(title) else None


def _host(url: str) -> str:
    host = urlparse(url).netloc.lower()
    return host[4:] if host.startswith("www.") else host


def storefront_closed_reason(response: "requests.Response", base_url: str) -> str | None:
    """Why a fetched home page is not a working shop, or None."""
    if response.history and _host(response.url) != _host(base_url):
        # e.g. an expired domain forwarding to a domain marketplace
        return f"home page redirects to {_host(response.url)}"
    if response.status_code == 200:
        return closed_storefront_reason(response.text)
    return None


def check_storefront_open(base_url: str, name: str, headers: dict | None = None) -> None:
    """Raise StorefrontClosedError when the store's home page is not a working shop.

    API-based scrapers keep getting products from a store in maintenance mode,
    which would publish links to a page that sells nothing.
    """
    try:
        response = requests.get(base_url, headers=headers, timeout=30)
    except requests.RequestException as error:
        raise ScraperError(f"{name} scraper - could not open {base_url}: {error}")
    reason = storefront_closed_reason(response, base_url)
    if reason:
        raise StorefrontClosedError(
            f"{name} scraper - storefront is closed or gated ({reason!r}); skipping"
        )


class TestError(Exception):
    pass


start_timestamp = str(datetime.datetime.now())


logger = logging.getLogger("scraper")
logger.setLevel(logging.DEBUG)
formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")


file_handler = logging.FileHandler(f"logs/scraper-{start_timestamp}.log")
file_handler.setLevel(logging.INFO)
file_handler.setFormatter(formatter)

console_handler = logging.StreamHandler()
console_handler.setLevel(logging.DEBUG)
console_handler.setFormatter(formatter)

logger.addHandler(file_handler)
logger.addHandler(console_handler)


def remove_tld(url):
    # Parse the URL
    parsed_url = urlparse(url)

    # Split the hostname to remove the TLD
    domain_parts = parsed_url.hostname.split(".")

    return domain_parts[1]


import asyncio
import aiohttp
from aiohttp import ClientSession


class AbstractBookScraper(ABC):
    def __init__(self, base_url, name, convert_rate=1):
        # ensure that the base url ends with a slash
        if not base_url.endswith("/"):
            base_url += "/"

        self.base_url = base_url
        self.name = name
        self.logger = logger
        self.urls_to_visit = set()
        self.visited_urls = set()
        self.all_books = []
        self.count = 0
        self.batch_size = 5
        self.strainer = SoupStrainer()
        self.headers = {
            "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7",
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "gzip, deflate, br",
            "DNT": "1",
            "Connection": "keep-alive",
            "Upgrade-Insecure-Requests": "1",
            "Sec-Fetch-Dest": "document",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Site": "none",
            "Sec-Fetch-User": "?1",
            "Cache-Control": "max-age=0",
        }
        self.batch_delay = 0  # Delay between batches in seconds

        self.error_count = 0
        self.ERROR_THRESHOLD = 20

        # Global pause gate: when cleared, all fetches wait until it's set again.
        # Used to back off every concurrent request on 429/503 responses.
        self._resume_event = asyncio.Event()
        self._resume_event.set()
        self._pause_lock = asyncio.Lock()

        # converting from GBP to USD
        self.convert_rate = convert_rate
        self.test_urls = []  # urls that should cover all possible cases

    @abstractmethod
    def extract_book_info(self, soup: BeautifulSoup, url) -> Book | None:
        pass

    @abstractmethod
    def is_product_url(self, url):
        pass

    def ignore_url(self, url) -> bool:
        return False

    def url_in_domain(self, url):
        return url.startswith(self.base_url)

    def write_to_csv(self, book_list):
        with open("csvs/" + self.name, "w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(
                file,
                fieldnames=[
                    "URL",
                    "Title",
                    "Author",
                    "Price",
                    "In Stock",
                    "Image",
                    "Editor",
                    "Edition",
                    "Year Published",
                    "Volumes",
                    "Pages",
                    "Binding",
                    "Weight",
                ],
            )
            writer.writeheader()
            for book in book_list:
                writer.writerow(book)

    def write_to_json(self):
        json.dump(self.all_books, open("jsons/" + self.name + ".json", "w"), indent=4)

    def save_lines_to_file(self, links, filename):
        with open(f"{filename}.txt", "w") as file:
            for link in links:
                file.write(str(link))
                file.write("\n")

    # in a method so that it can be overridden by some scrapers
    def add_book(self, book_info: Book) -> None:
        if book_info and book_info.instock:
            self.all_books.append(book_info.model_dump(exclude_none=True))

    async def _pause_all(self, delay: int, reason: str) -> None:
        """Pause every concurrent fetch for `delay` seconds.

        Only the first caller actually sleeps; others awaiting the event
        will resume together once the pause is lifted.
        """
        if self._pause_lock.locked():
            # Another task is already handling the global backoff; just wait.
            await self._resume_event.wait()
            return

        async with self._pause_lock:
            self._resume_event.clear()
            self.logger.warning(
                f"Pausing all fetches for {delay}s due to {reason}"
            )
            try:
                await asyncio.sleep(delay)
            finally:
                self._resume_event.set()
                self.logger.info("Resuming fetches after global backoff")

    async def fetch_page(
        self,
        session: ClientSession,
        url: str,
        referer: str = None,
        attempt: int = 1,
        max_attempts: int = 4,
    ) -> tuple[str, str]:
        # Wait if a global backoff is in progress (e.g. another task hit 429).
        await self._resume_event.wait()

        logger.info(f"Fetching page: {url}")

        headers = self.headers.copy()
        if referer:
            headers["Referer"] = referer
            headers["Sec-Fetch-Site"] = "same-origin"

        try:
            async with session.get(url, headers=headers, timeout=30) as response:
                if response.status == 200:
                    content = await response.content.read()
                    return url, content

                self.logger.error(
                    f"Failed to retrieve the page at {url}. Status code: {response.status}"
                )

                # transient errors: pause ALL concurrent fetches and retry
                if response.status in [503, 429, 301]:
                    self.error_count += 1
                    retry_after = response.headers.get("Retry-After")
                    try:
                        delay = int(retry_after) + 1 if retry_after else 2 ** attempt
                    except (TypeError, ValueError):
                        delay = 2 ** attempt

                    if attempt >= max_attempts:
                        raise ScraperError(
                            f"{response.status} error on {url} after {attempt} attempts"
                        )

                    await self._pause_all(delay, f"HTTP {response.status} on {url}")
                    return await self.fetch_page(
                        session, url, referer, attempt + 1, max_attempts
                    )

        except (asyncio.TimeoutError, aiohttp.ServerTimeoutError) as e:
            self.error_count += 1
            self.logger.error(
                f"Timeout on {url} (attempt {attempt}/{max_attempts}): {e}"
            )
            if attempt < max_attempts:
                delay = 2 ** attempt
                self.logger.info(
                    f"Retrying {url} in {delay} seconds (attempt {attempt + 1}/{max_attempts})"
                )
                await asyncio.sleep(delay)
                if self.error_count > self.ERROR_THRESHOLD:
                    raise ScraperError(f"Error threshold reached for {url}")
                return await self.fetch_page(
                    session, url, referer, attempt + 1, max_attempts
                )
            self.logger.error(f"Giving up on {url} after {attempt} timeout attempts")
        except ScraperError:
            raise
        except Exception as e:
            self.logger.error(f"Unexpected error on {url}: {e}")
            self.error_count += 1

        if self.error_count > self.ERROR_THRESHOLD:
            raise ScraperError(f"Error threshold reached for {url}")

        return url, None

    def get_cache(self, use_cached_links) -> None:
        with open(f"saved_progress/urls_to_visit_{use_cached_links}.txt", "r") as file:
            self.urls_to_visit = file.readlines()
            self.urls_to_visit = set([url.strip() for url in self.urls_to_visit])

        with open(f"saved_progress/visited_urls_{use_cached_links}.txt", "r") as file:
            self.visited_urls = file.readlines()
            self.visited_urls = set([url.strip() for url in self.visited_urls])

        with open(f"saved_progress/all_books_{use_cached_links}", "rb") as file:
            self.all_books = pickle.load(file)

    def test_base_url(self):
        response = requests.get(self.base_url, headers=self.headers, timeout=10)
        reason = storefront_closed_reason(response, self.base_url)
        if reason:
            raise StorefrontClosedError(
                f"{self.name} scraper - storefront is closed or gated ({reason!r}); skipping"
            )
        if response.status_code == 200:
            return True
        else:
            raise ScraperError(
                f"{self.name} scraper - Failed to reach {self.base_url}. Status code: {response.status_code}. Skipping scraper..."
            )

    async def crawl_product_pages(
        self, last_crawl_success=None, initial_urls=list(), use_cached_links=None
    ) -> list[dict]:
        self.logger.info(f"Crawling {self.name}")

        start = time.time()
        if use_cached_links:
            self.get_cache(use_cached_links)
        else:
            self.urls_to_visit = [self.base_url] + initial_urls

        # ensure that the url is actual available.
        self.test_base_url()

        self.count = 0

        async with aiohttp.ClientSession() as session:
            last_url = self.base_url  # Track last URL for referer header
            while self.urls_to_visit:
                tasks = []
                # Process URLs in batches
                # create a batch of URLs to visit
                batch_urls = []
                for _ in range(min(self.batch_size, len(self.urls_to_visit))):
                    url = self.urls_to_visit.pop()
                    if url in self.visited_urls:
                        continue
                    self.visited_urls.add(url)
                    batch_urls.append(url)
                    # Use base_url as referer for first batch, last_url for subsequent batches
                    referer = last_url if self.count > 0 else self.base_url
                    task = asyncio.create_task(self.fetch_page(session, url, referer))
                    tasks.append(task)

                # wait for all tasks to complete
                responses = await asyncio.gather(*tasks, return_exceptions=True)

                # Update last_url to the first URL from this batch for next referer
                if batch_urls:
                    last_url = batch_urls[0]

                # Process responses
                for url, result in zip(batch_urls, responses):
                    # Skip if result is an exception
                    if isinstance(result, Exception):
                        self.logger.error(f"Exception while fetching {url}: {result}")
                        self.count += 1
                        continue

                    # Unpack the tuple (url, content) returned by fetch_page
                    fetch_url, response = result

                    if response:
                        soup = None
                        # If it is a product page, extract book information
                        if self.is_product_url(url):
                            soup = BeautifulSoup(
                                response, "lxml", parse_only=self.strainer
                            )
                            try:
                                book_info = self.extract_book_info(soup, url)

                                if book_info is not None:
                                    try:
                                        book_info = Book(**book_info)
                                        book_info.price = round(book_info.price * self.convert_rate, 2)

                                    except ValidationError as e:
                                        logger.warning(
                                            f"Could not validate book info on {url}: {e}"
                                        )
                                        continue

                            except AttributeError:
                                logger.warning(
                                    f"Could not find essential book details on {url}"
                                )
                                continue

                            self.add_book(book_info)
                            if book_info is not None:
                                logger.info(
                                    f"SUCCESS - Added {book_info.title} to all books - {url}"
                                )

                        soup = BeautifulSoup(
                            response, "lxml", parse_only=SoupStrainer("a")
                        )

                        # Find all links on the page and add product links to the queue
                        new_links = [
                            link["href"] for link in soup.find_all("a", href=True)
                        ]
                        for link in new_links:
                            # make sure its actually a real url
                            try:
                                absolute_link = urljoin(url, link)
                            except ValueError:
                                # Skip malformed URLs (e.g., links with invalid characters like [xiii])
                                continue

                            if (
                                self.url_in_domain(absolute_link)
                                and not self.ignore_url(absolute_link)
                                and absolute_link not in self.visited_urls
                                and absolute_link not in self.urls_to_visit
                            ):
                                self.urls_to_visit.append(absolute_link)

                    self.count += 1

                # Add delay between batches to avoid rate limiting
                if self.urls_to_visit and self.batch_delay > 0:
                    await asyncio.sleep(self.batch_delay)
                    # if self.count % 25 == 0:
                    # self.save_lines_to_file(self.urls_to_visit, f"saved_progress/urls_to_visit_{start_timestamp}")
                    # self.save_lines_to_file(list(self.visited_urls), f"saved_progress/visited_urls_{start_timestamp}")
                    # logger.info(f'Saved progress at {self.count} links')

                    # self.write_to_json()

            self.logger.info(
                f"Finished crawling {self.name} in {time.time() - start} seconds"
            )
            return self.all_books
