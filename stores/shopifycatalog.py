"""Read Shopify's Storefront GraphQL API without crawling storefront pages."""

import json
import os
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests

from scraper import ScraperError

API_VERSION = "2026-10"
PRODUCT_PAGE_SIZE = 50
VARIANT_FIELDS = "nodes { price { amount currencyCode } availableForSale } pageInfo { hasNextPage endCursor }"
EXTRA_FIELDS = """
  tags
  author: metafield(namespace: "custom", key: "author") { type value }
  publisher: metafield(namespace: "custom", key: "publisher") { type value }
"""
VARIANT_QUERY = (
    """
query ProductVariants($id: ID!, $after: String!) {
  node(id: $id) { ... on Product { variants(first: 100, after: $after) { %s } } }
}
"""
    % VARIANT_FIELDS
)
COLLECTION_IDS_QUERY = """
query CollectionIds($collection: String!, $after: String) {
  collection(handle: $collection) {
    products(first: 250, after: $after, sortKey: ID) {
      nodes { id } pageInfo { hasNextPage endCursor }
    }
  }
}
"""


def _catalog_query(collection, include_metadata, incremental=False):
    arguments = "first: $first, after: $after, sortKey: ID"
    if incremental:
        arguments = "first: $first, after: $after, sortKey: UPDATED_AT, query: $search"
    products = """
      products(%s) {
        nodes {
          id handle title onlineStoreUrl updatedAt productType vendor descriptionHtml
          featuredImage { url }
          variants(first: 4) { %s }
          %s
        }
        pageInfo { hasNextPage endCursor }
      }
    """ % (
        arguments,
        VARIANT_FIELDS,
        EXTRA_FIELDS if include_metadata else "",
    )
    if collection:
        return (
            "query Catalog($first: Int!, $after: String, $collection: String!) { collection(handle: $collection) { "
            + products
            + " } }"
        )
    search_var = ", $search: String!" if incremental else ""
    return (
        f"query Catalog($first: Int!, $after: String{search_var}) {{ " + products + " }"
    )


def _retry_delay(header, attempt):
    if header:
        try:
            return max(0, int(header))
        except ValueError:
            try:
                date = parsedate_to_datetime(header)
                return max(0, (date - datetime.now(timezone.utc)).total_seconds())
            except (TypeError, ValueError, OverflowError):
                pass
    return 2 ** (attempt + 1)


def _request(session, url, query, variables, logger):
    for attempt in range(4):
        response = session.post(
            url,
            json={"query": query, "variables": variables},
            timeout=(10, 60),
            allow_redirects=False,
        )
        status = response.status_code
        if status == 200:
            try:
                payload = response.json()
            except ValueError as exc:
                raise ScraperError(
                    f"{url}: expected Storefront JSON, got a non-JSON response"
                ) from exc
            if not isinstance(payload, dict):
                raise ScraperError(f"{url}: malformed Storefront response")
            errors = payload.get("errors") or []
            if not errors:
                if not isinstance(payload.get("data"), dict):
                    raise ScraperError(f"{url}: Storefront response missing data")
                return payload["data"]
            if not all(
                e.get("extensions", {}).get("code") == "THROTTLED" for e in errors
            ):
                raise ScraperError(
                    f"{url}: Storefront query failed: {errors[0].get('message')}"
                )
            reason = "THROTTLED"
        elif status in (429, 503):
            reason = f"HTTP {status}"
        else:
            raise ScraperError(f"{url}: Storefront HTTP {status}")
        delay = _retry_delay(response.headers.get("Retry-After"), attempt)
        if attempt == 3 or delay > 120:
            raise ScraperError(
                f"{url}: Storefront {reason}; defer this crawl (retry delay {delay}s)"
            )
        if logger:
            logger.warning("%s: Storefront %s; retrying in %ss", url, reason, delay)
        time.sleep(delay)


def _nodes(first_page, next_page, label):
    """Do not let a failed or incomplete connection masquerade as a full crawl."""
    page = first_page
    seen = set()
    while True:
        if not isinstance(page, dict) or not isinstance(page.get("nodes"), list):
            raise ScraperError(f"{label}: missing connection nodes")
        info = page.get("pageInfo")
        if not isinstance(info, dict) or not isinstance(info.get("hasNextPage"), bool):
            raise ScraperError(f"{label}: missing pagination information")
        yield from page["nodes"]
        if not info["hasNextPage"]:
            return
        cursor = info.get("endCursor")
        if not page["nodes"] or not cursor or cursor in seen:
            raise ScraperError(f"{label}: Storefront cursor did not advance")
        seen.add(cursor)
        page = next_page(cursor)


def _metadata(field):
    if not field:
        return None
    kind, value = field.get("type"), field.get("value")
    if kind in ("single_line_text_field", "multi_line_text_field", "string"):
        return value.strip() or None
    if kind == "list.single_line_text_field":
        return ", ".join(json.loads(value)) or None
    # A reference's raw value is a Shopify GID, not an author's name.
    return None


def _session(token=None):
    session = requests.Session()
    session.headers.update(
        {"User-Agent": "BookCatalogScraper/1.0", "Accept": "application/json"}
    )
    if token:
        session.headers["X-Shopify-Storefront-Access-Token"] = token
    return session


def fetch_shopify_collection_ids(base_url, collection, *, logger=None):
    """Read public collection membership, without requesting product tags."""
    url = f"{base_url.rstrip('/')}/api/{API_VERSION}/graphql.json"
    with _session() as session:

        def page(cursor):
            data = _request(
                session,
                url,
                COLLECTION_IDS_QUERY,
                {"collection": collection, "after": cursor},
                logger,
            )
            if not data.get("collection"):
                raise ScraperError(f"{url}: collection {collection!r} not available")
            return data["collection"].get("products")

        return {
            node["id"]
            for node in _nodes(page(None), page, f"{url} collection {collection}")
        }


def _products_page(session, url, query, variables, logger):
    data = _request(session, url, query, variables, logger)
    if "collection" in variables:
        data = data.get("collection")
        if not data:
            raise ScraperError(
                f"{url}: collection {variables['collection']!r} not available"
            )
    return data.get("products")


def check_shopify_catalog(base_url, *, collection=None, token_env=None, logger=None):
    """Explicit health checks use the same endpoint, scope and credentials as the crawl."""
    url = f"{base_url.rstrip('/')}/api/{API_VERSION}/graphql.json"
    token = os.environ.get(token_env) if token_env else None
    with _session(token) as session:
        variables = {"first": 1, "after": None}
        if collection:
            variables["collection"] = collection
        page = _products_page(
            session, url, _catalog_query(collection, bool(token)), variables, logger
        )
        if not isinstance(page, dict) or not isinstance(page.get("nodes"), list):
            raise ScraperError(f"{url}: missing product connection")
        return True


def fetch_shopify_catalog(
    base_url, *, collection=None, token_env=None, logger=None, updated_since=None
):
    """Return every product matching the request or raise, never a partial result."""
    url = f"{base_url.rstrip('/')}/api/{API_VERSION}/graphql.json"
    token = os.environ.get(token_env) if token_env else None
    # Collection.products does not accept a search query. Never broaden a
    # collection to the whole shop just to apply an incremental filter.
    search = None
    if updated_since is not None and not collection:
        utc = (
            updated_since.astimezone(timezone.utc)
            if updated_since.tzinfo
            else updated_since.replace(tzinfo=timezone.utc)
        )
        stamp = utc.strftime("%Y-%m-%dT%H:%M:%SZ")
        # Round down for the search index; adapters compare exact timestamps.
        search = f"updated_at:>='{stamp}'"
    query = _catalog_query(collection, bool(token), bool(search))
    with _session(token) as session:

        def product_page(cursor):
            variables = {"first": PRODUCT_PAGE_SIZE, "after": cursor}
            if collection:
                variables["collection"] = collection
            if search:
                variables["search"] = search
            return _products_page(session, url, query, variables, logger)

        products = []
        for node in _nodes(product_page(None), product_page, url):

            def variant_page(cursor):
                data = _request(
                    session,
                    url,
                    VARIANT_QUERY,
                    {"id": node["id"], "after": cursor},
                    logger,
                )
                return (data.get("node") or {}).get("variants")

            variants = [
                {
                    "price": v["price"]["amount"],
                    "currency_code": v["price"]["currencyCode"],
                    "available": v["availableForSale"],
                }
                for v in _nodes(
                    node.get("variants"), variant_page, f"{url} product {node['id']}"
                )
            ]
            products.append(
                {
                    "id": node["id"],
                    "title": node["title"],
                    "handle": node["handle"],
                    "online_store_url": node["onlineStoreUrl"],
                    "updated_at": node["updatedAt"],
                    "product_type": node["productType"],
                    "vendor": node["vendor"],
                    "body_html": node["descriptionHtml"],
                    "tags": node["tags"] if token else None,
                    "images": (
                        [{"src": node["featuredImage"]["url"]}]
                        if node.get("featuredImage")
                        else []
                    ),
                    "variants": variants,
                    "author": _metadata(node.get("author")),
                    "publisher": _metadata(node.get("publisher")),
                }
            )
        return products


def shopify_unit_price(raw) -> float | None:
    """products.json prices are decimal strings. product.js prices are integer cents."""
    if isinstance(raw, str):
        try:
            return float(raw)
        except ValueError:
            return None
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, int):
        return round(raw / 100, 2)
    if isinstance(raw, float):
        return float(raw)
    return None
