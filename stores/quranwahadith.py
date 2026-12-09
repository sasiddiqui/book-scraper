# Quran wa Hadith (India) - WooCommerce, public Store API, prices in INR.
# Mostly Urdu books; Arabic darsi kutub too. Large general catalog, so drop
# the clearly non-religious or non-book categories.
from stores.woostorescraper import WooStoreScraper

EXCLUDED_CATEGORIES = [
    876,    # Adab Shayri (Urdu poetry and literature)
    2581,   # Magazines
    6761,   # BUMS Books (Unani medicine syllabus)
    471,    # Shop Hindi Books
    8009,   # Marathi Books
    1659,   # Islamic Gifts
    8198,   # Shia Books
    10950,  # Barae Deedar (display only)
]


class QuranWaHadith(WooStoreScraper):
    def __init__(self):
        super().__init__(
            "Quran wa Hadith",
            "https://quranwahadith.com",
            convert_rate=None,
            exclude_category_ids=EXCLUDED_CATEGORIES,
        )
