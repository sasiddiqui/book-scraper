import html
import re
from typing import Optional

from pydantic import BaseModel, field_validator

_TAG_RE = re.compile(r"<[^>]+>")
_PLACEHOLDER_IMAGE_RE = re.compile(
    r"no[-_]?image|placeholder|default[-_]?image|image[-_]?coming[-_]?soon|pinit_fg_", re.I
)
# Author / publisher values that mean "none".
_PLACEHOLDER_NAMES = {"", "n/a", "na", "none", "null", "unknown", "various", "-", "مجهول"}


def _clean(value: Optional[str], strip_tags: bool = False) -> Optional[str]:
    """Unescape HTML entities, optionally drop tags, collapse whitespace."""
    if value is None:
        return None
    # Unescape before stripping so double-encoded markup (&lt;p&gt;) goes too,
    # then strip again: the second unescape can turn &lt;script&gt; into a tag.
    text = html.unescape(str(value))
    if strip_tags and "<" in text:
        text = html.unescape(_TAG_RE.sub(" ", text))
        text = _TAG_RE.sub(" ", text).replace("<", " ").replace(">", " ")
    text = " ".join(text.split())
    return text or None


class Book(BaseModel):
    title: str
    price: float
    url: str
    instock: bool
    image: Optional[str] = None
    source: str

    publisher: Optional[str] = None
    author: Optional[str] = None
    authorArabic: Optional[str] = None
    description: Optional[str] = None

    titleNormalized: Optional[str] = None
    authorNormalized: Optional[str] = None
    authorArabicNormalized: Optional[str] = None
    publisherNormalized: Optional[str] = None

    # Every scraper's text goes through here, so stray entities (&#8211;),
    # newlines and double spaces never reach the site.
    @field_validator("title", mode="before")
    @classmethod
    def _clean_title(cls, value):
        cleaned = _clean(value)
        if not cleaned:
            raise ValueError("empty title")
        return cleaned

    @field_validator("author", "authorArabic", "publisher", mode="before")
    @classmethod
    def _clean_names(cls, value):
        value = _clean(value)
        if value and value.strip(" .-").lower() in _PLACEHOLDER_NAMES:
            return None
        return value

    @field_validator("description", mode="before")
    @classmethod
    def _clean_description(cls, value):
        return _clean(value, strip_tags=True)

    @field_validator("image", mode="before")
    @classmethod
    def _clean_image(cls, value):
        if not value or not str(value).strip():
            return None
        value = str(value).strip()
        if value.startswith("//"):
            value = "https:" + value
        # data: URIs, relative paths and "no image" placeholders are not covers.
        if not value.startswith(("http://", "https://")) or _PLACEHOLDER_IMAGE_RE.search(value):
            return None
        return value

    @field_validator("price", mode="after")
    @classmethod
    def _round_price(cls, value):
        # A $0 listing ("price on request", placeholder) would rank as the
        # cheapest offer for that book everywhere on the site.
        if not value > 0:
            raise ValueError("price must be positive")
        return round(value, 2)

    def __str__(self):
        return f"{self.title} by {self.author} - ${self.price}"


# Unambiguous non-book listings that stores mix into their catalogs. Kept
# narrow on purpose: books *about* hijab, perfume, prayer etc. must stay.
_NON_BOOK_RE = re.compile(
    r"\b\d+(?:\.\d+)?\s?ml\b"                      # 6 ml attar / oud
    r"|\b(?:33|99|100|101)\s?beads\b"                # tasbih beads
    r"|\b(?:prayer|salah)\s+(?:mat|rug)s?\b"
    r"|\bstarter\s+kit\b"                            # new-Muslim gift bundles
    r"|\bgift\s?card\b|\btote\s?bag\b|\bpen\s+set\b"
    r"|\brefume\b|\bperfume\s+(?:oil|spray)\b"
    r"|\bhoney\b.*\b\d+\s?g\b",
    re.IGNORECASE,
)


def is_non_book_title(title: str | None) -> bool:
    return bool(title and _NON_BOOK_RE.search(title))


def clean_books(books: list, logger=None) -> list[dict]:
    """Validate scraper output (Book objects or dicts) through Book so every
    store gets the same cleaning; records that fail validation are dropped."""
    cleaned = []
    dropped = 0
    for book in books or []:
        try:
            data = book.model_dump() if isinstance(book, BaseModel) else book
            if is_non_book_title(data.get("title")):
                dropped += 1
                continue
            cleaned.append(Book(**data).model_dump(exclude_none=True))
        except Exception as error:  # noqa: BLE001 - any bad record is skipped
            dropped += 1
            if logger:
                logger.warning(f"Dropping invalid book {getattr(book, 'get', lambda k: None)('url')}: {error}")
    if dropped and logger:
        logger.warning(f"clean_books: dropped {dropped}/{len(books)} invalid or non-book records")
    return cleaned
