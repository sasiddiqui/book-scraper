from stores.irsad import Irsad

GRAPH_PAGE = """
<html><head>
<script type="application/ld+json">
{
  "@context": "https://schema.org",
  "@graph": [
    {"@type": "Organization", "name": "irsad"},
    {
      "@type": "Product",
      "name": "Tarihul Fikh",
      "image": ["https://example.com/a.jpg"],
      "brand": {"@type": "Brand", "name": "Dar"},
      "offers": {
        "price": "100",
        "priceCurrency": "TRY",
        "availability": "https://schema.org/InStock"
      }
    }
  ]
}
</script>
</head></html>
"""

ROOT_PAGE = """
<script type="application/ld+json">
{"@type": "Product", "name": "Root Book", "offers": {"price": "10", "priceCurrency": "USD", "availability": "https://schema.org/InStock"}}
</script>
"""


def test_graph_jsonld_is_a_product():
    book = Irsad().extract_book_info(GRAPH_PAGE, "https://www.irsad.com.tr/tarih")

    assert book["title"] == "Tarihul Fikh"
    assert book["publisher"] == "Dar"
    assert book["image"] == "https://example.com/a.jpg"
    assert book["instock"] is True
    assert book["price"] == 2.7


def test_root_product_jsonld_still_parses():
    book = Irsad().extract_book_info(ROOT_PAGE, "https://www.irsad.com.tr/root")

    assert book["title"] == "Root Book"
    assert book["price"] == 10


def test_out_of_stock_page_is_marked_for_deletion():
    scraper = Irsad()
    url = "https://www.irsad.com.tr/oos"
    page = ROOT_PAGE.replace("InStock", "OutOfStock")

    assert scraper.extract_book_info(page, url) is None
    assert scraper.urls_marked_sold_out == [url]
