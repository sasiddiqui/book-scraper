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
from stores.anadolukitapevi import Anadolukitapevi
from stores.safinatulnajat import SafinatUlNajat
from stores.islamicbookstore import IslamicBookstore
from stores.jarirbooks import JarirBooks
from stores.meccabooks import MeccaBooks
from stores.turath import TurathPublishing
from stores.whitethreadpress import WhiteThreadPress
from stores.imamghazali import ImamGhazali
from stores.mawlanabooks import MawlanaBooks
from stores.assubki import AsSubkiBooks
from stores.usmanibookcentre import UsmaniBookCentre
from stores.barakat import BarakatBookshop
from stores.dartaymiyyah import DarTaymiyyah
from stores.quranwahadith import QuranWaHadith
from stores.muhibalkutub import MuhibAlKutub
from stores.idara import Idara
from stores.arabicbookslondon import ArabicBooksLondon
from stores.sallastores import Suotuor, AlRawy, Bookshelvess, AlKutubiyeen, DarAlMinhaj, DarAlHadarah
from stores.shopifystores import TadabburBooks, DarAlTaqwa, AlIhsanShop, FurqaanBookstore, DarAmmar, HabibIslamicBookstore, RevertMuslimah, DarulKutub, BookFanar, DeenSquare
from stores.rushd import Rushd
from upload import BookManager, StatusManager
from book import clean_books
from scraper import StorefrontClosedError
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
    "anadolukitapevi": Anadolukitapevi,
    "safinatulnajat": SafinatUlNajat,
    "islamicbookstore": IslamicBookstore,
    "jarirbooks": JarirBooks,
    "meccabooks": MeccaBooks,
    "turath": TurathPublishing,
    "whitethreadpress": WhiteThreadPress,
    "imamghazali": ImamGhazali,
    "mawlanabooks": MawlanaBooks,
    "assubki": AsSubkiBooks,
    "usmani": UsmaniBookCentre,
    "barakat": BarakatBookshop,
    "dartaymiyyah": DarTaymiyyah,
    "quranwahadith": QuranWaHadith,
    "muhibalkutub": MuhibAlKutub,
    "idara": Idara,
    "arabicbookslondon": ArabicBooksLondon,
    "suotuor": Suotuor,
    "alrawy": AlRawy,
    "bookshelvess": Bookshelvess,
    "alkutubiyeen": AlKutubiyeen,
    "alminhaj": DarAlMinhaj,
    "daralhadarah": DarAlHadarah,
    "tadabbur": TadabburBooks,
    "daraltaqwa": DarAlTaqwa,
    "alihsan": AlIhsanShop,
    "furqaan": FurqaanBookstore,
    "darammar": DarAmmar,
    "habib": HabibIslamicBookstore,
    "revertmuslimah": RevertMuslimah,
    "darulkutub": DarulKutub,
    "bookfanar": BookFanar,
    "deensquare": DeenSquare,
    "rushd": Rushd,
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
            Anadolukitapevi,
            SafinatUlNajat,
            JarirBooks,
            IslamicBookstore,
            MeccaBooks,
            TurathPublishing,
            WhiteThreadPress,
            ImamGhazali,
            MawlanaBooks,
            AsSubkiBooks,
            UsmaniBookCentre,
            BarakatBookshop,
            DarTaymiyyah,
            QuranWaHadith,
            MuhibAlKutub,
            Idara,
            ArabicBooksLondon,
            Suotuor,
            AlRawy,
            Bookshelvess,
            AlKutubiyeen,
            DarAlMinhaj,
            DarAlHadarah,
            TadabburBooks,
            DarAlTaqwa,
            AlIhsanShop,
            FurqaanBookstore,
            DarAmmar,
            HabibIslamicBookstore,
            RevertMuslimah,
            DarulKutub,
            BookFanar,
            DeenSquare,
            Rushd,
        ]
        logger.info("Running all scrapers")

    db = BookManager()
    status = StatusManager(scrapers)

    for scraper in scrapers:
        try:
            scrape = scraper()
            status.set_status(scrape.name)

            start_time = datetime.now()
            last_success = None if ignore_success else (
                status.status.get(scrape.name, {}).get("last_crawl_success") or None
            )
            books = await scrape.crawl_product_pages(last_crawl_success= last_success if not ignore_success else None)
            books = clean_books(books, logger)

            time_to_crawl = datetime.now() - start_time
            new_books = 0
            # ensures that some books were actually found
            if books:
                if not no_save:
                    # No incremental watermark => the scraper saw the whole catalog,
                    # so upload_books can safely prune delisted books for this source.
                    new_books = db.upload_books(
                        scrape.name, books, full_crawl=(last_success is None)
                    )

        except Exception as e:

            time_to_crawl = datetime.now() - start_time
            if isinstance(e, StorefrontClosedError) and not no_save:
                try:
                    db.mark_source_unavailable(scrape.name)
                except Exception as mark_error:
                    logger.error(f"Could not hide {scrape.name} books: {mark_error}")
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
                    if books and crawl_watermark is not None
                    else (datetime.now() if books else None)
                ),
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
