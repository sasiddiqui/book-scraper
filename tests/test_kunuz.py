from stores.kunuz import Kunuz

DETAILS_HTML = """
<div class="alkunuz-book-details">
  <div class="alkunuz-details-grid">
    <div class="alkunuz-detail">
      <span>Author</span>
      <strong>Issa Meyer</strong>
    </div>
    <div class="alkunuz-detail">
      <span>Publisher</span>
      <strong>Zaman Books</strong>
    </div>
    <div class="alkunuz-detail">
      <span>Pages</span>
      <strong>212</strong>
    </div>
  </div>
</div>
"""


def _product(**overrides):
    product = {
        "title": "A Short History of the Umayyads",
        "handle": "a-short-history-of-the-umayyads",
        "vendor": "Zaman Books",
        "body_html": "<p>  The first hereditary dynasty.  </p>",
        "images": [
            {
                "src": "https://cdn.shopify.com/s/files/1/0965/0592/1876/files/umayyads.jpg"
            }
        ],
        "variants": [{"price": "20.00", "available": True}],
    }
    product.update(overrides)
    return product


def test_details_reads_author_and_publisher():
    details = Kunuz()._details(DETAILS_HTML)

    assert details == {"author": "Issa Meyer", "publisher": "Zaman Books"}


def test_product_info_converts_gbp_and_uses_page_details():
    book = Kunuz()._product_info(
        _product(),
        {"author": "Issa Meyer", "publisher": "Zaman Books"},
    )

    assert book["title"] == "A Short History of the Umayyads"
    assert book["author"] == "Issa Meyer"
    assert book["publisher"] == "Zaman Books"
    assert book["price"] == 26.6
    assert book["instock"] is True
    assert book["description"] == "The first hereditary dynasty."
    assert book["url"] == (
        "https://alkunuz.co.uk/products/a-short-history-of-the-umayyads"
    )
    assert book["image"].startswith("https://cdn.shopify.com/")
    assert book["source"] == "Kunuz"


def test_product_info_falls_back_to_vendor_and_skips_bad_rows():
    scraper = Kunuz()
    book = scraper._product_info(_product(vendor="  Maktabah al-Bushra  "), {})

    assert "author" not in book
    assert book["publisher"] == "Maktabah al-Bushra"
    assert scraper._product_info(_product(title="  ")) is None
    assert scraper._product_info(_product(variants=[{"price": "nope"}])) is None
