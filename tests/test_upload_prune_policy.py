import ast
import asyncio
import runpy
import sys
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from stores.catalog_policy import (
    FULL_CATALOG,
    INCREMENTAL,
    auto_full_prune_days,
    full_prune_due,
)


def _mapping_keys() -> list[str]:
    tree = ast.parse((Path(__file__).resolve().parents[1] / "main.py").read_text())
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        for target in node.targets:
            if isinstance(target, ast.Name) and target.id == "STORE_MAPPING":
                return [key.value for key in node.value.keys]
    raise AssertionError("STORE_MAPPING missing")


def test_store_mapping_matches_catalog_policy():
    assert set(_mapping_keys()) == set(FULL_CATALOG) | set(INCREMENTAL)
    assert set(FULL_CATALOG).isdisjoint(INCREMENTAL)


def test_full_catalog_classes_force_prune():
    for name, cls in FULL_CATALOG.items():
        assert cls.force_full_catalog is True, name


def test_incremental_classes_do_not_force_prune():
    for name, cls in INCREMENTAL.items():
        assert getattr(cls, "force_full_catalog", False) is False, name


def test_auto_full_prune_days_defaults_off(monkeypatch):
    monkeypatch.delenv("AUTO_FULL_PRUNE_DAYS", raising=False)
    assert auto_full_prune_days() == 0
    assert full_prune_due(None, 0, datetime(2026, 12, 6)) is False


def test_full_prune_due_when_interval_elapsed():
    now = datetime(2026, 12, 6)
    assert full_prune_due(None, 7, now) is True
    assert full_prune_due(datetime(2026, 12, 1), 7, now) is False
    assert full_prune_due(datetime(2026, 11, 1), 7, now) is True
    assert full_prune_due(datetime(2026, 11, 29, tzinfo=timezone.utc), 7, now) is True


def test_delete_by_urls_chunks_and_dedupes(monkeypatch):
    monkeypatch.setattr("pymongo.mongo_client.MongoClient", MagicMock())
    namespace = runpy.run_path(
        "upload.py", init_globals={"open": lambda _: StringIO("unused")}
    )
    manager = object.__new__(namespace["BookManager"])
    # runpy returns a copy of the module dict. The method closes over the original.
    manager.delete_by_urls.__func__.__globals__["UPSERT_CHUNK"] = 2
    manager.books = Mock()
    manager.books.delete_many.side_effect = [
        Mock(deleted_count=2),
        Mock(deleted_count=1),
    ]

    deleted = manager.delete_by_urls("Src", ["a", "a", "", "b", "c"])

    assert deleted == 3
    assert manager.books.delete_many.call_args_list[0].args[0] == {
        "source": "Src",
        "url": {"$in": ["a", "b"]},
    }
    assert manager.books.delete_many.call_args_list[1].args[0] == {
        "source": "Src",
        "url": {"$in": ["c"]},
    }


def _run_store(monkeypatch, store, status_doc, env=None):
    if env is None:
        monkeypatch.delenv("AUTO_FULL_PRUNE_DAYS", raising=False)
    else:
        monkeypatch.setenv("AUTO_FULL_PRUNE_DAYS", env)
    manager, status = Mock(), Mock()
    monkeypatch.setitem(
        sys.modules,
        "upload",
        SimpleNamespace(BookManager=lambda: manager, StatusManager=lambda _: status),
    )
    monkeypatch.setitem(sys.modules, "enrich_authors", SimpleNamespace())
    main = runpy.run_path("main.py")["main"]
    main.__globals__["STORE_MAPPING"]["test"] = lambda: store
    status.status = status_doc
    with pytest.raises(SystemExit) as exit_info:
        asyncio.run(main("test"))
    assert exit_info.value.code == 0
    return manager, status


@pytest.mark.parametrize(
    "can_prune,incremental,force_full,expected_full_crawl",
    [
        (False, False, False, False),
        (True, False, False, True),
        (True, True, False, False),
        (True, True, True, True),
        (False, True, True, False),
    ],
)
def test_full_crawl_follows_prune_flags(
    monkeypatch, can_prune, incremental, force_full, expected_full_crawl
):
    books = [{"url": "https://shop.example/products/one"}]
    store = SimpleNamespace(
        name="Other",
        force_full_catalog=force_full,
        can_prune_catalog=can_prune,
        last_crawl_watermark=None,
        urls_marked_sold_out=[],
    )
    store.crawl_product_pages = AsyncMock(return_value=books)
    status_doc = (
        {"Other": {"last_crawl_success": datetime(2026, 11, 1)}}
        if incremental
        else {}
    )

    manager, _status = _run_store(monkeypatch, store, status_doc)

    manager.upload_books.assert_called_once_with(
        "Other", books, full_crawl=expected_full_crawl
    )
    manager.delete_by_urls.assert_not_called()


def test_sold_out_url_is_deleted_and_instock_url_is_kept(monkeypatch):
    instock = {"url": "https://shop.example/in"}
    sold_out = "https://shop.example/oos"
    store = SimpleNamespace(
        name="Other",
        force_full_catalog=False,
        can_prune_catalog=True,
        last_crawl_watermark=None,
        urls_marked_sold_out=[sold_out, instock["url"]],
    )
    store.crawl_product_pages = AsyncMock(return_value=[instock])

    manager, _status = _run_store(monkeypatch, store, {})

    manager.upload_books.assert_called_once_with(
        "Other", [instock], full_crawl=True
    )
    manager.delete_by_urls.assert_called_once_with("Other", [sold_out])


def test_auto_full_prune_ignores_watermark_when_due(monkeypatch):
    books = [{"url": "https://shop.example/one"}]
    store = SimpleNamespace(
        name="Other",
        force_full_catalog=False,
        can_prune_catalog=True,
        last_crawl_watermark=None,
        urls_marked_sold_out=[],
    )
    store.crawl_product_pages = AsyncMock(return_value=books)
    watermark = datetime(2026, 11, 1)

    manager, status = _run_store(
        monkeypatch,
        store,
        {
            "Other": {
                "last_crawl_success": watermark,
                "last_full_prune": datetime(2020, 1, 1),
            }
        },
        env="7",
    )

    store.crawl_product_pages.assert_awaited_once_with(last_crawl_success=None)
    manager.upload_books.assert_called_once_with("Other", books, full_crawl=True)
    assert status.update_status.call_args.kwargs["last_full_prune"] is not None


def test_auto_full_prune_stays_off_by_default(monkeypatch):
    books = [{"url": "https://shop.example/one"}]
    store = SimpleNamespace(
        name="Other",
        force_full_catalog=False,
        can_prune_catalog=True,
        last_crawl_watermark=None,
        urls_marked_sold_out=[],
    )
    store.crawl_product_pages = AsyncMock(return_value=books)
    watermark = datetime(2026, 11, 1)

    manager, status = _run_store(
        monkeypatch,
        store,
        {
            "Other": {
                "last_crawl_success": watermark,
                "last_full_prune": datetime(2020, 1, 1),
            }
        },
    )

    store.crawl_product_pages.assert_awaited_once_with(last_crawl_success=watermark)
    manager.upload_books.assert_called_once_with("Other", books, full_crawl=False)
    assert status.update_status.call_args.kwargs["last_full_prune"] is None


def test_recent_full_prune_keeps_incremental_crawl(monkeypatch):
    books = [{"url": "https://shop.example/one"}]
    store = SimpleNamespace(
        name="Other",
        force_full_catalog=False,
        can_prune_catalog=True,
        last_crawl_watermark=None,
        urls_marked_sold_out=[],
    )
    store.crawl_product_pages = AsyncMock(return_value=books)
    watermark = datetime(2026, 11, 1)

    manager, _status = _run_store(
        monkeypatch,
        store,
        {
            "Other": {
                "last_crawl_success": watermark,
                "last_full_prune": datetime.now(),
            }
        },
        env="7",
    )

    store.crawl_product_pages.assert_awaited_once_with(last_crawl_success=watermark)
    manager.upload_books.assert_called_once_with("Other", books, full_crawl=False)


def test_force_full_catalog_does_not_drop_watermark(monkeypatch):
    books = [{"url": "https://shop.example/one"}]
    store = SimpleNamespace(
        name="Other",
        force_full_catalog=True,
        can_prune_catalog=True,
        last_crawl_watermark=None,
        urls_marked_sold_out=[],
    )
    store.crawl_product_pages = AsyncMock(return_value=books)
    watermark = datetime(2026, 11, 1)

    manager, _status = _run_store(
        monkeypatch,
        store,
        {
            "Other": {
                "last_crawl_success": watermark,
                "last_full_prune": datetime(2020, 1, 1),
            }
        },
        env="7",
    )

    store.crawl_product_pages.assert_awaited_once_with(last_crawl_success=watermark)
    manager.upload_books.assert_called_once_with("Other", books, full_crawl=True)
