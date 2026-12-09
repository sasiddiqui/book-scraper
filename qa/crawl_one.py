"""Run one store's real scraper (no DB) and dump its books to JSON.
usage: qa/crawl_one.py <store_key> <out.json> <budget_seconds>

Sitemap stores crawl a random 150-URL sample; everything else runs its normal
full crawl, cut off at the budget (books found so far are kept). Output goes
through book.clean_books, as main.py does before upload."""
import asyncio, json, logging, os, random, sys, time, types
out = os.path.abspath(sys.argv[2])  # before the chdir below
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)
os.chdir(REPO)  # scraper.py writes logs/ relative to the cwd
sys.modules["upload"] = types.SimpleNamespace(BookManager=None, StatusManager=None)
sys.modules["enrich_authors"] = types.ModuleType("enrich_authors")
import main
from stores.sitemapldscraper import SitemapLdScraper

key, budget = sys.argv[1], float(sys.argv[3])
logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s",
                    filename=out.replace(".json", ".log"), filemode="w")
random.seed(42)
scraper = main.STORE_MAPPING[key]()
if isinstance(scraper, SitemapLdScraper):
    orig = scraper._collect_product_urls
    scraper._collect_product_urls = lambda since: (lambda u: random.sample(u, min(150, len(u))))(orig(since))

result = None
def dump(status, err=None):
    from book import clean_books
    books = clean_books(list(result or getattr(scraper, "all_books", None) or []))
    json.dump({"store": key, "name": scraper.name, "status": status, "error": err,
               "elapsed": time.time() - t0, "books": books}, open(out, "w"), ensure_ascii=False)

t0 = time.time()
import signal
class HardTimeout(Exception): pass
def _alarm(*_): raise HardTimeout()
signal.signal(signal.SIGALRM, _alarm); signal.alarm(int(budget) + 120)
try:
    result = asyncio.run(asyncio.wait_for(scraper.crawl_product_pages(), budget))
    dump("complete")
except (asyncio.TimeoutError, TimeoutError, HardTimeout):
    dump("timeout")
except Exception as e:
    dump("error", f"{type(e).__name__}: {e}")
