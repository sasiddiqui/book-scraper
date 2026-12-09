"""Data-quality check on 100 random books per store.

Static checks on every sampled record, then a live check: fetch each product
page and compare title / price / stock to the page's own JSON-LD or og: meta,
and check the image URL responds.

usage: qa/check.py [store ...]   (reads qa/out/<store>.json, writes qa/report/)
QA_OUT / QA_REPORT pick other directories under qa/.
"""
import asyncio
import html
import json
import os
import random
import re
import sys
import unicodedata
from collections import Counter, defaultdict
from difflib import SequenceMatcher
from urllib.parse import urlparse, unquote

import aiohttp

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from stores.currency import to_usd  # noqa: E402
from stores.sitemapldscraper import find_product_ld, parse_offer  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, os.environ.get("QA_OUT", "out"))
REPORT = os.path.join(HERE, os.environ.get("QA_REPORT", "report"))
os.makedirs(REPORT, exist_ok=True)
SAMPLE = 100
UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
# Shopify throttles per client IP across all shops: check these one at a time.
SHOPIFY = set(
    "kunuz ummahspot imamghazali meccabooks turath whitethreadpress tadabbur daraltaqwa "
    "alihsan furqaan darammar habib revertmuslimah darulkutub bookfanar deensquare "
    "abuhanifah buraq jqubookstore jarirbooks alhidaayah".split()
)

# Fallback currency per store when a page gives a price without a currency.
NATIVE = {
    "albadr": "GBP", "ismaeel": "GBP", "qurtuba": "GBP", "salafi": "GBP",
    "zakariyya": "GBP", "assubki": "GBP", "osman": "GBP", "safinatulnajat": "GBP",
    "sifatusafwa": "EUR", "jqubookstore": "CAD", "irsad": "TRY",
    "tahsilyayinevi": "TRY", "anadolukitapevi": "TRY", "kastntinya": "TRY",
    "daraltaqwa": "GBP", "revertmuslimah": "GBP", "darulkutub": "GBP",
    "darammar": "CAD", "habib": "CAD", "alihsan": "AUD", "tadabbur": "PKR",
    "bookfanar": "AED", "deensquare": "AED", "usmani": "GBP", "barakat": "GBP",
    "dartaymiyyah": "GBP", "arabicbookslondon": "GBP", "mathjer": "INR",
    "quranwahadith": "INR", "idara": "INR", "muhibalkutub": "EGP",
    "suotuor": "SAR", "alrawy": "SAR", "bookshelvess": "SAR",
    "alkutubiyeen": "SAR", "alminhaj": "SAR", "daralhadarah": "SAR", "rushd": "SAR",
}

AR_DIACRITICS = re.compile(r"[ؐ-ًؚ-ٰٟۖ-ۭـ]")


def norm(text: str) -> str:
    text = html.unescape(text or "")
    text = unicodedata.normalize("NFKC", text).lower()
    text = AR_DIACRITICS.sub("", text)
    text = re.sub("[إأآٱ]", "ا", text)
    text = text.replace("ى", "ي").replace("ة", "ه").replace("ؤ", "و").replace("ئ", "ي")
    text = re.sub(r"[^\w\s]", " ", text)
    return " ".join(text.split())


def title_score(a: str, b: str) -> float:
    a, b = norm(a), norm(b)
    if not a or not b:
        return 0.0
    if a in b or b in a:
        return 1.0
    ta, tb = set(a.split()), set(b.split())
    jacc = len(ta & tb) / max(1, min(len(ta), len(tb)))
    return max(jacc, SequenceMatcher(None, a, b).ratio())


# --- static checks ------------------------------------------------------------

HTML_RE = re.compile(r"<[a-z/][^>]*>|&[a-z]+;|&#\d+;", re.I)
PRICE_IN_TITLE = re.compile(r"(£|\$|€|﷼|ر\.س|SAR|USD|GBP|Rs\.?|TL)\s?\d|\d\s?(£|\$|€|TL|SAR|ريال)", re.I)
PLACEHOLDER = re.compile(r"placeholder|no[-_]?image|default[-_]?image|coming[-_]soon", re.I)
JUNK_PERSON = re.compile(r"^(unknown|n/?a|none|null|-|various|author|publisher|مجهول)$", re.I)


def static_issues(book: dict, store_name: str, store_host: str) -> list[str]:
    issues = []
    title = book.get("title") or ""
    if len(title.strip()) < 3:
        issues.append("title:empty/short")
    if HTML_RE.search(title):
        issues.append("title:html/entity")
    if title != title.strip() or "  " in title or "\n" in title or "\t" in title:
        issues.append("title:whitespace")
    if len(title) > 250:
        issues.append("title:too-long")
    if PRICE_IN_TITLE.search(title):
        issues.append("title:has-price")
    if norm(title) == norm(store_name):
        issues.append("title:is-store-name")

    price = book.get("price")
    if not isinstance(price, (int, float)) or price <= 0:
        issues.append("price:non-positive")
    else:
        if price < 1:
            issues.append("price:<$1")
        if price > 1500:
            issues.append("price:>$1500")
        if abs(round(price, 2) - price) > 1e-9:
            issues.append("price:not-rounded")

    url = book.get("url") or ""
    p = urlparse(url)
    if p.scheme not in ("http", "https"):
        issues.append("url:not-absolute")
    elif store_host and not p.netloc.replace("www.", "").endswith(store_host):
        issues.append("url:off-domain")
    if p.fragment:
        issues.append("url:fragment")

    img = book.get("image")
    if not img:
        issues.append("image:missing")
    else:
        if not img.startswith(("http://", "https://")):
            issues.append("image:not-absolute")
        if PLACEHOLDER.search(img):
            issues.append("image:placeholder")
        if " " in img:
            issues.append("image:space-in-url")

    for field in ("author", "publisher"):
        v = book.get(field)
        if v is None:
            continue
        if not str(v).strip() or JUNK_PERSON.match(str(v).strip()):
            issues.append(f"{field}:junk")
        if HTML_RE.search(str(v)):
            issues.append(f"{field}:html/entity")
        if len(str(v)) > 150:
            issues.append(f"{field}:too-long")
        if norm(v) == norm(store_name):
            issues.append(f"{field}:is-store-name")
        if title and norm(v) == norm(title):
            issues.append(f"{field}:equals-title")
    desc = book.get("description")
    if desc and HTML_RE.search(desc):
        issues.append("description:html/entity")
    if book.get("instock") is not True:
        issues.append("instock:not-true")
    return issues


# --- live checks --------------------------------------------------------------

META_RE = {
    "og:title": re.compile(r'<meta[^>]+property=["\']og:title["\'][^>]+content=["\']([^"\']*)', re.I),
    "price": re.compile(
        r'<meta[^>]+property=["\'](?:og|product):price:amount["\'][^>]+content=["\']([^"\']*)', re.I
    ),
    "currency": re.compile(
        r'<meta[^>]+property=["\'](?:og|product):price:currency["\'][^>]+content=["\']([^"\']*)', re.I
    ),
}
MAINT = re.compile(r"maintenance|coming soon|under construction|opening soon|enter (store )?using password|password protected", re.I)
TITLE_TAG = re.compile(r"<title[^>]*>(.*?)</title>", re.I | re.S)
H1 = re.compile(r"<h1[^>]*>(.*?)</h1>", re.I | re.S)


def _meta(page: str, key: str):
    m = META_RE[key].search(page)
    return html.unescape(m.group(1)).strip() if m else None


async def fetch(session, url, method="GET"):
    """GET a page (or, for method IMG, the first KB of an image)."""
    headers = {"User-Agent": UA, "Accept-Encoding": "gzip, deflate"}
    if method == "IMG":
        headers["Range"] = "bytes=0-1023"
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=40),
                               allow_redirects=True, headers=headers) as r:
            body = b"" if method == "IMG" else await r.read()
            return r.status, str(r.url), body.decode("utf-8", "replace"), r.headers.get("content-type", "")
    except Exception as e:  # noqa: BLE001
        return None, url, f"{type(e).__name__}: {e}", ""


async def live_check(session, key, book, sem, delay):
    async with sem:
        res = {"url": book["url"], "issues": []}
        status, final_url, page, _ = await fetch(session, book["url"])
        res["status"] = status
        if status != 200:
            res["issues"].append(f"live:http-{status}")
            if status is None:
                res["error"] = page[:200]
        else:
            if urlparse(final_url).path.rstrip("/") != urlparse(book["url"]).path.rstrip("/") and unquote(
                urlparse(final_url).path.rstrip("/")) != unquote(urlparse(book["url"]).path.rstrip("/")):
                res["redirected_to"] = final_url
            ld = find_product_ld(page) or {}
            names = [n for n in (ld.get("name") if isinstance(ld.get("name"), str) else None,
                                 _meta(page, "og:title")) if n]
            if not names:
                t = TITLE_TAG.search(page) or H1.search(page)
                if t:
                    names.append(re.sub(r"<[^>]+>", " ", html.unescape(t.group(1))).strip())
            names = [n for n in names if n and n.strip()]  # empty <title>/og:title
            res["page_title"] = names[0] if names else None
            tt = TITLE_TAG.search(page)
            if tt and MAINT.search(tt.group(1)):
                res["issues"].append("live:site-maintenance/password")
                res["unverifiable"] = True
                return res
            score = max((title_score(book["title"], n) for n in names), default=None)
            res["title_score"] = score
            if score is not None and score < 0.5:
                res["issues"].append("live:title-mismatch")

            price, cur, instock = parse_offer(ld) if ld else (None, None, False)
            if price is None:
                mp = _meta(page, "price")
                try:
                    price = float(mp.replace(",", "")) if mp else None
                except ValueError:
                    price = None
                cur = _meta(page, "currency")
                instock = None
            res["page_price"], res["page_currency"] = price, cur
            if price:
                usd = to_usd(price, cur, NATIVE.get(key, "USD"))
                res["page_usd"] = usd
                if usd:
                    diff = (book["price"] - usd) / usd
                    res["price_diff"] = round(diff, 3)
                    if abs(diff) > 0.06:
                        res["issues"].append("live:price-mismatch")
            if ld and ld.get("offers") and instock is False and book.get("instock"):
                res["issues"].append("live:page-says-out-of-stock")
            if not ld and price is None:
                res["unverifiable"] = True
        if book.get("image"):
            istatus, _, _, ctype = await fetch(session, book["image"], "IMG")
            res["image_status"] = istatus
            if istatus not in (200, 206):
                res["issues"].append(f"image:http-{istatus}")
            elif ctype and not ctype.startswith("image/"):
                res["issues"].append(f"image:content-type {ctype.split(';')[0]}")
        if delay:
            await asyncio.sleep(delay)
        return res


async def check_store(session, path):
    data = json.load(open(path))
    key, name = data["store"], data["name"]
    books = data["books"]
    rng = random.Random(7)
    pool = [b for b in books if b.get("instock")] or books
    sample = rng.sample(pool, min(SAMPLE, len(pool)))
    hosts = Counter(urlparse(b.get("url", "")).netloc.replace("www.", "") for b in books)
    store_host = hosts.most_common(1)[0][0] if hosts else ""

    urls = Counter(b.get("url") for b in books)
    dup_urls = sum(c - 1 for c in urls.values() if c > 1)
    titles = Counter(norm(b.get("title", "")) for b in books)

    static = [static_issues(b, name, store_host) for b in sample]
    shop = key in SHOPIFY
    sem = asyncio.Semaphore(1 if shop else 2)
    live = await asyncio.gather(
        *(live_check(session, key, b, sem, 3.0 if shop else 0.5) for b in sample)
    )
    rows = []
    for b, s, l in zip(sample, static, live):
        rows.append({"book": b, "static": s, "live": l, "issues": s + l["issues"]})

    prices = sorted(b["price"] for b in books if isinstance(b.get("price"), (int, float)))
    summary = {
        "store": key, "name": name, "crawl_status": data["status"], "crawl_error": data["error"],
        "crawl_elapsed_min": round(data["elapsed"] / 60, 1), "books": len(books),
        "sampled": len(sample), "dup_urls": dup_urls,
        "dup_titles": sum(c - 1 for t, c in titles.items() if c > 1 and t),
        "median_usd": prices[len(prices) // 2] if prices else None,
        "pct_author": round(100 * sum(1 for b in books if b.get("author")) / max(1, len(books))),
        "pct_publisher": round(100 * sum(1 for b in books if b.get("publisher")) / max(1, len(books))),
        "pct_image": round(100 * sum(1 for b in books if b.get("image")) / max(1, len(books))),
        "pct_desc": round(100 * sum(1 for b in books if b.get("description")) / max(1, len(books))),
        "issue_counts": dict(Counter(i for r in rows for i in r["issues"]).most_common()),
        "unverifiable": sum(1 for r in rows if r["live"].get("unverifiable")),
        "redirected": sum(1 for r in rows if r["live"].get("redirected_to")),
    }
    json.dump({"summary": summary, "rows": rows}, open(os.path.join(REPORT, f"{key}.json"), "w"),
              ensure_ascii=False, indent=1)
    return summary


async def main(stores):
    paths = [os.path.join(OUT, f"{s}.json") for s in stores] if stores else sorted(
        os.path.join(OUT, f) for f in os.listdir(OUT) if f.endswith(".json") and f != "test.json")
    conn = aiohttp.TCPConnector(limit=60, limit_per_host=4, ssl=False)
    async with aiohttp.ClientSession(connector=conn) as session:
        # Shopify stores one at a time (shared rate limit), others concurrently.
        shop_paths = [p for p in paths if os.path.basename(p)[:-5] in SHOPIFY]
        other = [p for p in paths if p not in shop_paths]

        async def shop_lane():
            out = []
            for p in shop_paths:
                out.append(await check_store(session, p))
            return out

        res = await asyncio.gather(shop_lane(), *(check_store(session, p) for p in other))
    summaries = res[0] + list(res[1:])
    for s in sorted(summaries, key=lambda s: s["store"]):
        print(json.dumps(s, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:]))
