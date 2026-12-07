from book import Book
from stores.islamicbookstore import IslamicBookstore

PAGE_HTML = """
<script>var PAGE_ATTRS = {'storeId': 'islamicbookstore-com', 'itemId': '14301', 'isOrderable': '1', 'name': 'The Fathers and Sons of Deoband', 'salePrice': '12.95', 'catNamePath': 'Books'};</script>
<link href="http://schema.org/InStock" itemprop="availability">
<div class="caption">Author: Shaykh al Hadith</div>
"""

OOS_JS = """
	if (document.getElementById('cf-avail'))
		document.getElementById('cf-avail').innerHTML = '<span style=color:red;>Out of Stock</span>';
"""

IN_STOCK_JS = """
	if (document.getElementById('cf-avail'))
		document.getElementById('cf-avail').innerHTML = '<span style=color:green;>2 items are in-stock</span>';
"""

BATCH_JS = """
	if (document.getElementById('cf-avail0'))
		document.getElementById('cf-avail0').innerHTML = '<span style=color:red;>Out of Stock</span>';
	if (document.getElementById('cf-avail1'))
		document.getElementById('cf-avail1').innerHTML = '<span style=color:green;>1 items are in-stock</span>';
"""


def test_page_schema_says_in_stock_when_orderable():
    book = IslamicBookstore()._extract_from_html(
        PAGE_HTML, "https://www.islamicbookstore.com/14301.html"
    )

    assert book["instock"] is True
    assert book["title"] == "The Fathers and Sons of Deoband"


def test_inventory_script_marks_out_of_stock():
    scraper = IslamicBookstore()

    assert scraper.stock_from_inventory(OOS_JS, ["14301"]) == {"14301": False}
    assert scraper.stock_from_inventory(IN_STOCK_JS, ["b7598"]) == {"b7598": True}
    assert scraper.stock_from_inventory(BATCH_JS, ["14301", "b7598"]) == {
        "14301": False,
        "b7598": True,
    }


def test_out_of_stock_book_is_marked_for_deletion():
    scraper = IslamicBookstore()
    url = "https://www.islamicbookstore.com/14301.html"
    scraper.add_book(
        Book(
            url=url,
            source="Islamic Bookstore",
            title="The Fathers and Sons of Deoband",
            price=12.95,
            instock=False,
        )
    )

    assert scraper.all_books == []
    assert scraper.urls_marked_sold_out == [url]
