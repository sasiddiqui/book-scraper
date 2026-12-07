"""Which crawls may delete catalog URLs that were missing from the upload batch.

FULL: every successful run enumerates the catalog. ``force_full_catalog`` is True,
so pruning does not wait for ``last_crawl_success`` to be empty.

INCREMENTAL: the crawl is a slice once a watermark exists. Prune only on the
first run, ``--ignore-success``, or when ``AUTO_FULL_PRUNE_DAYS`` is due.
A URL fetched and found sold out is still deleted on incremental runs.
"""

import os
from datetime import datetime, timedelta

from stores.abuhanifah import AbuHanifah
from stores.albadr import AlBadrBooksScraper
from stores.albalagh import AlBalagh
from stores.alhidaayah import AlHidayaah
from stores.assubki import AsSubkiBooks
from stores.buraq import Buraq
from stores.daralmuttaqin import DarAlMuttaqin
from stores.darulhikmah import DarulHikmah
from stores.daruliman import Daruliman
from stores.imamghazali import ImamGhazali
from stores.irfan import Irfan
from stores.irsad import Irsad
from stores.islamicbookstore import IslamicBookstore
from stores.ismaeel import IsmaeelScraper
from stores.jarirbooks import JarirBooks
from stores.jqubookstore import JquBookstore
from stores.kastntinya import Kastntinya
from stores.kunuz import Kunuz
from stores.maktabahalhidayah import MaktabahAlHidayah
from stores.mawlanabooks import MawlanaBooks
from stores.meccabooks import MeccaBooks
from stores.osman import OsmanScraper
from stores.qurtuba import Qurtuba
from stores.safinatulnajat import SafinatUlNajat
from stores.salafi import Salafi
from stores.sifatusafwa import SifatuSafwa
from stores.tahsilyayinevi import TahsilYayinevi
from stores.turath import TurathPublishing
from stores.ummahspot import UmmahSpot
from stores.whitethreadpress import WhiteThreadPress
from stores.zakariyya import ZakariyyaBooksScraper

# Every successful run reads the catalog these stores mean to sell.
FULL_CATALOG = {
    "ismaeel": IsmaeelScraper,
    "albadr": AlBadrBooksScraper,
    "qurtuba": Qurtuba,
    "albalagh": AlBalagh,
    "salafi": Salafi,
    "kastntinya": Kastntinya,
    "assubki": AsSubkiBooks,
    "irsad": Irsad,
    "irfan": Irfan,
    "darulhikmah": DarulHikmah,
    "tahsilyayinevi": TahsilYayinevi,
    "maktabahalhidayah": MaktabahAlHidayah,
    "daralmuttaqin": DarAlMuttaqin,
    "ummahspot": UmmahSpot,
}

# Watermark, sitemap lastmod, or Shopify updatedAt. Prune only on a full pass.
INCREMENTAL = {
    "zakariyya": ZakariyyaBooksScraper,
    "sifatusafwa": SifatuSafwa,
    "osman": OsmanScraper,
    "daruliman": Daruliman,
    "islamicbookstore": IslamicBookstore,
    "mawlanabooks": MawlanaBooks,
    "safinatulnajat": SafinatUlNajat,
    "alhidaayah": AlHidayaah,
    "kunuz": Kunuz,
    "buraq": Buraq,
    "abuhanifah": AbuHanifah,
    "jqubookstore": JquBookstore,
    "jarirbooks": JarirBooks,
    "meccabooks": MeccaBooks,
    "turath": TurathPublishing,
    "whitethreadpress": WhiteThreadPress,
    "imamghazali": ImamGhazali,
}


def auto_full_prune_days() -> int:
    """Days between forced full crawls. ``0`` (the default) leaves the feature off."""
    raw = os.getenv("AUTO_FULL_PRUNE_DAYS", "0")
    try:
        days = int(raw)
    except (TypeError, ValueError):
        return 0
    return days if days > 0 else 0


def full_prune_due(last_full_prune, interval_days: int, now: datetime) -> bool:
    if interval_days <= 0:
        return False
    if last_full_prune is None:
        return True
    if getattr(last_full_prune, "tzinfo", None) is not None:
        last_full_prune = last_full_prune.replace(tzinfo=None)
    if getattr(now, "tzinfo", None) is not None:
        now = now.replace(tzinfo=None)
    return now - last_full_prune >= timedelta(days=interval_days)
