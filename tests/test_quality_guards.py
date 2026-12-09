import pytest
from pydantic import ValidationError

from book import Book, clean_books
from scraper import closed_storefront_reason, storefront_closed_reason
from stores.albadr import AlBadrBooksScraper
from bs4 import BeautifulSoup


def _book(**overrides):
    data = {"title": "t", "price": 1, "url": "https://s.test/p", "instock": True, "source": "S"}
    data.update(overrides)
    return data


def test_book_cleans_text_fields():
    book = Book(
        **_book(
            title="  Sharh &#8211; Usul\n\n al-Fiqh ",
            author="Ibn  Qudamah\xa0",
            publisher="   ",
            description="<p>Classic &amp; <b>long</b></p>\n text",
            image="//cdn.test/a.jpg",
            price=31.200000000000003,
        )
    )
    assert book.title == "Sharh – Usul al-Fiqh"
    assert book.author == "Ibn Qudamah"
    assert book.publisher is None
    assert book.description == "Classic & long text"
    assert book.image == "https://cdn.test/a.jpg"
    assert book.price == 31.2


def test_book_rejects_blank_title():
    with pytest.raises(ValidationError):
        Book(**_book(title=" \n "))


def test_clean_books_drops_invalid_and_accepts_models():
    out = clean_books([_book(), _book(price=""), Book(**_book(title="b"))])
    assert [b["title"] for b in out] == ["t", "b"]


@pytest.mark.parametrize(
    "title",
    [
        "Site is undergoing maintenance",
        "Maintainance Mode &#8211; Osman Books",
        "Coming Soon",
        "Enter store using password",
    ],
)
def test_closed_storefront_detected(title):
    assert closed_storefront_reason(f"<html><title>{title}</title></html>")


@pytest.mark.parametrize(
    "title", ["Dar al-Taqwa – Islamic Books", "Verifying your connection...", "Just a moment..."]
)
def test_open_or_bot_checked_storefront_not_closed(title):
    # A bot check blocks our IP, not the shop: it must never hide a catalog.
    assert closed_storefront_reason(f"<title>{title}</title>") is None


class _Resp:
    def __init__(self, url, status=200, text="<title>Shop</title>", redirected=True):
        self.url, self.status_code, self.text = url, status, text
        self.history = [object()] if redirected else []


def test_offdomain_redirect_is_closed():
    base = "https://www.anadolukitapevi.com/"
    assert storefront_closed_reason(_Resp("https://expireddomains.com/domain/x"), base)
    assert storefront_closed_reason(_Resp("https://anadolukitapevi.com/tr/"), base) is None
    assert storefront_closed_reason(_Resp(base, status=403, redirected=False), base) is None


def test_albadr_title_and_publisher_from_short_description():
    html = """
    <h1 class="product_title entry-title">Sharh Nuzhat Al-Nazar – Shaykh Al-Uthaymin</h1>
    <div class="woocommerce-product-details__short-description">
      <h3>شرح نزهة النظر &#8211; الشيخ العثيمين</h3>
      <h3>تحقيق: فلان</h3>
      <h3>مؤسسة الشيخ محمد بن صالح العثيمين الخيرية</h3>
    </div>
    <p class="price">£14.00</p><p class="stock in-stock">1 in stock</p>
    """
    info = AlBadrBooksScraper().extract_book_info(BeautifulSoup(html, "lxml"), "u")
    assert info["title"] == "Sharh Nuzhat Al-Nazar – Shaykh Al-Uthaymin | شرح نزهة النظر – الشيخ العثيمين"
    assert info["publisher"] == "مؤسسة الشيخ محمد بن صالح العثيمين الخيرية"


@pytest.mark.parametrize("value", ["n/a", " N/A ", "Unknown", "-", "none"])
def test_placeholder_names_dropped(value):
    assert Book(**_book(author=value, publisher=value)).author is None


def test_zero_price_rejected():
    with pytest.raises(ValidationError):
        Book(**_book(price=0))


@pytest.mark.parametrize(
    "image",
    [
        "data:image/svg+xml,%3Csvg%3E",
        "/wp-content/uploads/noimage.jpg",
        "https://x.test/wp-content/uploads/woocommerce-placeholder-600x600.png",
        "//assets.pinterest.com/images/pidgets/pinit_fg_en_rect_red_20.png",
    ],
)
def test_placeholder_images_dropped(image):
    assert Book(**_book(image=image)).image is None


@pytest.mark.parametrize(
    "title",
    [
        "WHITE OUD 6 ml Surrati Refume",
        "East African, Islamic Prayer 99 beads, Tasbih,Tasbeeh",
        "Prayer Rug - Maroon 38 Bulk",
        "Childrens prayer mat different designs",
        "Al-Ihsan Gift Card",
        "Dar Al Taqwa Illustrated Tote Bag",
        "Classic Calligraphy Pen Set, 5 Nib",
        "Pure Black Seed mountain Honey / Kalonji - with Ginger 250g",
        "My Salah Mat - Interactive Kids Prayer Mat (Learn to Pray)",
        "Premium Essential Starter Kit - Female",
    ],
)
def test_non_book_titles(title):
    from book import is_non_book_title

    assert is_non_book_title(title)


@pytest.mark.parametrize(
    "title",
    [
        "The Perfume-Seller & the Blacksmith",
        "The Treatise on the Hijab",
        "The Virtues and Rulings of Salat at-Tasbih",
        "Pand Nama Attar, Nasihate",
        "Maktoobat Shaikhul Islam (Ml. Hussain Ahmad Madani)",
        "The Rivers of Milk and Honey (Quran Stories for Little Hearts)",
        "Qasidah Burdah – The Poem of the Scarf",
        "سلسلة حكايات سجادة صلاة 1/7",
        "The Book of Manners",
    ],
)
def test_books_about_those_things_kept(title):
    from book import is_non_book_title

    assert not is_non_book_title(title)


def test_description_double_encoded_script_is_stripped():
    from book import _clean

    out = _clean("<p>Good book &amp;lt;script&amp;gt;alert(1)&amp;lt;/script&amp;gt;</p>", strip_tags=True)
    assert "<" not in out and ">" not in out
    assert out.startswith("Good book")


def test_sitemap_only_follows_own_host():
    from stores.sitemapldscraper import SitemapLdScraper

    s = SitemapLdScraper.__new__(SitemapLdScraper)
    s.base_url = "https://rushd.sa/"
    assert s._on_site("https://rushd.sa/p/1")
    assert s._on_site("https://www.rushd.sa/p/1")
    assert not s._on_site("https://evil.example/p/1")
    assert not s._on_site("javascript:alert(1)")
    assert not s._on_site("http://169.254.169.254/latest/")
