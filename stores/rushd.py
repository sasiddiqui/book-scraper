# Maktabat al-Rushd (Saudi Arabia) - Zid store; product pages carry Product
# JSON-LD. Zid shows prices in the visitor's currency, which the JSON-LD names.
import re

from stores.sitemapldscraper import SitemapLdScraper, clean_text


class Rushd(SitemapLdScraper):
    def __init__(self):
        super().__init__(
            "https://rushd.sa/",
            "Maktabat al-Rushd",
            sitemap_urls=["https://rushd.sa/sitemap.xml"],
            sitemap_filter_re=r"sitemap_products",
            product_url_re=r"/products/",
            default_currency="SAR",
        )

    # The description is a run of "label: value" fields with the line breaks
    # lost, e.g. "المؤلف: X الناشر: Yنوع الغلاف: مجلد..."; split on the labels.
    _LABELS = ("المؤلف", "الناشر", "المحقق", "نوع الغلاف", "رقم الطبعة", "تاريخ النشر")
    _FIELD_RE = re.compile(
        r"(%s)\s*:\s*(.*?)\s*(?=(?:%s)\s*:|$)" % ("|".join(_LABELS), "|".join(_LABELS)),
        re.DOTALL,
    )
    # "the author" as publisher means self-published: no publisher to show.
    _SELF_PUBLISHED = {"المؤلف", "المؤلفة"}

    def extra_fields(self, product: dict, url: str, page_html: str) -> dict:
        fields = {}
        for label, value in self._FIELD_RE.findall(clean_text(product.get("description")) or ""):
            value = value.strip(" -/")
            if value and label not in fields:
                fields[label] = value
        extra = {"author": fields.get("المؤلف")}
        publisher = fields.get("الناشر")
        if publisher and publisher not in self._SELF_PUBLISHED:
            extra["publisher"] = publisher
        return extra
