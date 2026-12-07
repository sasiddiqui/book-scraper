import asyncio
import runpy
import sys
from datetime import datetime, timezone
from io import StringIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from stores.meccabooks import MeccaBooks


def test_missing_metadata_is_restored_by_source_and_url(monkeypatch):
    # upload.py normally connects during import. Never open credentials or a DB.
    monkeypatch.setattr("pymongo.mongo_client.MongoClient", MagicMock())
    cls = runpy.run_path(
        "upload.py", init_globals={"open": lambda _: StringIO("unused")}
    )["BookManager"]
    manager = object.__new__(cls)
    manager.books = Mock()
    manager.books.find.return_value = [
        {
            "url": "a",
            "author": "Known author",
            "authorArabic": "اسم",
            "publisher": "Old press",
        }
    ]
    books = [{"url": "a", "publisher": "New press"}, {"url": "b"}]
    manager.restore_missing_details("Turath Publishing", books)
    query = manager.books.find.call_args.args[0]
    assert query == {"source": "Turath Publishing", "url": {"$in": ["a", "b"]}}
    assert books == [
        {
            "url": "a",
            "author": "Known author",
            "authorArabic": "اسم",
            "publisher": "New press",
        },
        {"url": "b"},
    ]


@pytest.mark.parametrize(
    "shopify,authoritative,incremental,expected_prune",
    [
        (True, False, False, False),
        (True, True, False, True),
        (True, True, True, False),
        (False, False, False, False),
    ],
)
def test_cli_upload_prunes_only_authoritative_full_catalogs(
    monkeypatch, shopify, authoritative, incremental, expected_prune
):
    manager, status = Mock(), Mock()
    monkeypatch.setitem(
        sys.modules,
        "upload",
        SimpleNamespace(BookManager=lambda: manager, StatusManager=lambda _: status),
    )
    monkeypatch.setitem(sys.modules, "enrich_authors", SimpleNamespace())
    main = runpy.run_path("main.py")["main"]
    store = MeccaBooks() if shopify else SimpleNamespace(name="Other")
    store.can_prune_catalog = authoritative
    store.last_crawl_watermark = datetime(2026, 12, 1, tzinfo=timezone.utc)
    books = [{"url": "https://shop.example/products/one"}]
    store.crawl_product_pages = AsyncMock(return_value=books)
    main.__globals__["STORE_MAPPING"]["test"] = lambda: store
    status.status = (
        {store.name: {"last_crawl_success": datetime(2026, 11, 1)}}
        if incremental
        else {}
    )
    with pytest.raises(SystemExit) as exit_info:
        asyncio.run(main("test"))
    assert exit_info.value.code == 0
    manager.upload_books.assert_called_once_with(
        store.name, books, full_crawl=expected_prune
    )
    if shopify:
        manager.restore_missing_details.assert_called_once_with(store.name, books)
    else:
        manager.restore_missing_details.assert_not_called()
    manager.delete_by_urls.assert_not_called()
