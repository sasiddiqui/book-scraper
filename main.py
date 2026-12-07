import asyncio
import argparse
from datetime import datetime
from stores.maktabahalhidayah import MaktabahAlHidayah
from stores.zakariyya import ZakariyyaBooksScraper
from stores.ismaeel import IsmaeelScraper
from stores.albadr import AlBadrBooksScraper
from stores.alhidaayah import AlHidayaah
from stores.qurtuba import Qurtuba
from stores.sifatusafwa import SifatuSafwa
from stores.albalagh import AlBalagh
from stores.kunuz import Kunuz
from stores.buraq import Buraq
from stores.salafi import Salafi
from stores.ummahspot import UmmahSpot
from stores.daralmuttaqin import DarAlMuttaqin
from stores.kastntinya import Kastntinya
from stores.abuhanifah import AbuHanifah
from stores.irfan import Irfan
from stores.jqubookstore import JquBookstore
from stores.irsad import Irsad
from stores.darulhikmah import DarulHikmah
from stores.daruliman import Daruliman
from stores.osman import OsmanScraper
from stores.tahsilyayinevi import TahsilYayinevi
from stores.safinatulnajat import SafinatUlNajat
from stores.islamicbookstore import IslamicBookstore
from stores.jarirbooks import JarirBooks
from stores.meccabooks import MeccaBooks
from stores.turath import TurathPublishing
from stores.whitethreadpress import WhiteThreadPress
from stores.imamghazali import ImamGhazali
from stores.mawlanabooks import MawlanaBooks
from stores.shopifybooks import ShopifyBookStore
from stores.assubki import AsSubkiBooks
from stores.catalog_policy import auto_full_prune_days, full_prune_due
from upload import BookManager, StatusManager
import enrich_authors
import logging
from dotenv import load_dotenv


logger = logging.getLogger("scraper")

# Store name mapping to scraper classes
STORE_MAPPING = {
    "zakariyya": ZakariyyaBooksScraper,
    "ismaeel": IsmaeelScraper,
    "albadr": AlBadrBooksScraper,
    "alhidaayah": AlHidayaah,
    "qurtuba": Qurtuba,
    "sifatusafwa": SifatuSafwa,
    "albalagh": AlBalagh,
    "kunuz": Kunuz,
    "buraq": Buraq,
    "salafi": Salafi,
    "maktabahalhidayah": MaktabahAlHidayah,
    "ummahspot": UmmahSpot,
    "daralmuttaqin": DarAlMuttaqin,
    "kastntinya": Kastntinya,
    "abuhanifah": AbuHanifah,
    "irfan": Irfan,
    "jqubookstore": JquBookstore,
    "irsad": Irsad,
    "darulhikmah": DarulHikmah,
    "daruliman": Daruliman,
    "osman": OsmanScraper,
    "tahsilyayinevi": TahsilYayinevi,
    "safinatulnajat": SafinatUlNajat,
    "islamicbookstore": IslamicBookstore,
    "jarirbooks": JarirBooks,
    "meccabooks": MeccaBooks,
    "turath": TurathPublishing,
    "whitethreadpress": WhiteThreadPress,
    "imamghazali": ImamGhazali,
    "mawlanabooks": MawlanaBooks,
    "assubki": AsSubkiBooks,
}


async def main(store_name=None, no_save=False, enrich=False, ignore_success=False):

    # await AlBadrBooksScraper().crawl_product_pages()
    # await IsmaeelScraper().crawl_product_pages()
    # await ZakariyyaBooksScraper().crawl_product_pages()
    # await Kunuz().crawl_product_pages()
    # await Qurtuba().crawl_product_pages()
    # await SifatuSafwa().crawl_product_pages()
    # await AlHidayaah().crawl_product_pages()
    # await AlBalagh().crawl_product_pages()
    # await Kitaabun().crawl_product_pages()
    # await Buraq().crawl_product_pages()

    # Select scrapers based on store_name parameter
    if store_name:
        if store_name not in STORE_MAPPING:
            logger.error(
                f"Unknown store: {store_name}. Available stores: {', '.join(STORE_MAPPING.keys())}"
            )
            return
        scrapers = [STORE_MAPPING[store_name]]
        logger.info(f"Running scraper for store: {store_name}")
    else:
        scrapers = [
            MeccaBooks,
            TurathPublishing,
            WhiteThreadPress,
            ImamGhazali,
            ZakariyyaBooksScraper,
            AlHidayaah,
            Qurtuba,
            IsmaeelScraper,
            SifatuSafwa,
            AlBadrBooksScraper,
            Buraq,
            AlBalagh,
            Kunuz,
            Salafi,
            MaktabahAlHidayah,
            UmmahSpot,
            DarAlMuttaqin,
            Kastntinya,
            AbuHanifah,
            Irfan,
            JquBookstore,
            Irsad,
            DarulHikmah,
            Daruliman,
            OsmanScraper,
            TahsilYayinevi,
            SafinatUlNajat,
            JarirBooks,
            IslamicBookstore,
            MawlanaBooks,
            AsSubkiBooks,
        ]
        logger.info("Running all scrapers")

    db = BookManager()
    status = StatusManager(scrapers)

    for scraper in scrapers:
        books = None
        try:
            scrape = scraper()
            status.set_status(scrape.name)

            start_time = datetime.now()
            stored_success = None if ignore_success else (
                status.status.get(scrape.name, {}).get("last_crawl_success") or None
            )
            last_success = stored_success
            auto_prune = False
            # Incremental stores only see a slice after the first success.
            # A periodic full pass is what lets pruning remove delisted URLs.
            if (
                stored_success is not None
                and not getattr(scrape, "force_full_catalog", False)
                and full_prune_due(
                    status.status.get(scrape.name, {}).get("last_full_prune"),
                    auto_full_prune_days(),
                    start_time,
                )
            ):
                logger.info(
                    "%s: last full prune is older than AUTO_FULL_PRUNE_DAYS; "
                    "ignoring last_crawl_success",
                    scrape.name,
                )
                last_success = None
                auto_prune = True

            books = await scrape.crawl_product_pages(last_crawl_success=last_success)

            time_to_crawl = datetime.now() - start_time
            new_books = 0
            if not no_save:
                can_prune = getattr(scrape, "can_prune_catalog", False)
                # An empty batch is not a catalog. Skip prune so a failed
                # crawl cannot delete the source.
                full_crawl = bool(books) and can_prune and (
                    last_success is None
                    or getattr(scrape, "force_full_catalog", False)
                )
                logger.info(
                    "%s: full_crawl=%s can_prune_catalog=%s books=%d",
                    scrape.name,
                    full_crawl,
                    can_prune,
                    len(books) if books else 0,
                )
                if books:
                    if isinstance(scrape, ShopifyBookStore):
                        db.restore_missing_details(scrape.name, books)
                    new_books = db.upload_books(
                        scrape.name, books, full_crawl=full_crawl,
                    )
                    legacy_match = getattr(scrape, "is_legacy_catalog_url", None)
                    if full_crawl and callable(legacy_match):
                        db.delete_matching_urls(scrape.name, legacy_match)
                uploaded_urls = {
                    book.get("url")
                    for book in (books or [])
                    if isinstance(book, dict)
                }
                sold_out = [
                    url
                    for url in dict.fromkeys(
                        getattr(scrape, "urls_marked_sold_out", None) or []
                    )
                    if url and url not in uploaded_urls
                ]
                if sold_out:
                    db.delete_by_urls(scrape.name, sold_out)
            stamp_full_prune = (
                datetime.now()
                if (ignore_success or auto_prune or stored_success is None)
                else None
            )

        except Exception as e:

            time_to_crawl = datetime.now() - start_time
            logger.error(f"Critical Error in {scrape.name}: {e}", exc_info=True)
            status.update_status(
                scrape.name,
                error=e.__str__(),
                last_crawled=datetime.now(),
                time_to_crawl=time_to_crawl.seconds / 60,
            )

        else:
            crawl_watermark = getattr(scrape, "last_crawl_watermark", None)
            status.update_status(
                scrape.name,
                error=None,
                last_crawled=datetime.now(),
                time_to_crawl=time_to_crawl.seconds / 60,
                new_books=new_books,
                last_crawl_success=(
                    crawl_watermark
                    if crawl_watermark is not None and (
                        books or (last_success is not None and isinstance(scrape, ShopifyBookStore))
                    )
                    else (datetime.now() if books else None)
                ),
                last_full_prune=stamp_full_prune,
            )

        logger.info(f"Finished {scrape.name} in {time_to_crawl.seconds/60} minutes. {len(books) if books else 0} books found.")

    if not no_save and enrich:
        try:
            status.set_status("enriching")
            await enrich_authors.run_async()
        except Exception as e:
            logger.error(f"Author enrichment failed: {e}", exc_info=True)

    status.set_status("idle")

    logger.info("All scrapers finished. Exiting...")
    exit(0)


if __name__ == "__main__":
    if not load_dotenv():
        raise ValueError("No .env file found")

    parser = argparse.ArgumentParser(
        description="Book scraper with optional store selection"
    )
    parser.add_argument("--store", type=str, help="Run scraper for specific store only")
    parser.add_argument(
        "--no-save", action="store_true", help="Do not save books to database"
    )
    parser.add_argument(
        "--enrich",
        action="store_true",
        help="Run the post-scrape LLM author enrichment pass",
    )
    parser.add_argument(
        "--ignore-success",
        action="store_true",
        help="Do not pass last crawl success (full crawl for scrapers that support incremental updates)",
    )
    args = parser.parse_args()

    asyncio.run(
        main(args.store, args.no_save, args.enrich, args.ignore_success)
    )
