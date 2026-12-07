# Technical plan: remove sold-out / delisted books from the catalog

Hand this document to an implementation agent. Scope is the `book-scraper` repo only; coordinate with `Islamic-Book-Compare` only if product policy changes (delete vs `instock=false`).

---

## 1. Problem statement

**Observed:** Old sold-out books stay in MongoDB (and may still appear as in-stock) for most stores.

**Root causes (all must be addressed):**

| # | Cause | Where |
|---|--------|--------|
| A | DB deletion only runs when `upload_books(..., full_crawl=True)`. After the first successful crawl, `main.py` always passes `full_crawl=False`. | `main.py:158–165`, `upload.py:345–370` |
| B | Many scrapers **omit** OOS items from the upload batch (`add_book`, Shopify filter, Irsad `return None`). Omitted URLs are never updated to `instock=false`; they only disappear if pruned. | `scraper.py:146–148`, `stores/shopifybooks.py:193–194`, `stores/irsad.py:99–104` |
| C | Incremental crawls only see a **subset** of URLs. A book that goes OOS without being re-fetched stays stale in DB. Shopify incremental uses `updated_since`; stock-only changes may not bump `updated_at`. | `stores/shopifybooks.py`, sitemap `lastmod` scrapers |
| D | Four paths **upsert OOS** (`instock=false`) by design—they never delete. | `stores/islamicbookstore.py:96–100`, `stores/wooscraper.py`, `stores/shopifyscraper.py`, `stores/woostorescraper.py` |
| E | Shopify `can_prune_catalog` is only consulted for `ShopifyBookStore` and can be `False` (Mecca, Imam Ghazali without token). | `main.py:159–162`, `stores/shopifybooks.py:156–171` |

**Deletion mechanism today:** `existing_urls - scraped_urls` → `delete_many` (with `DELETION_SAFETY_RATIO = 0.5` guard). No per-URL delete on `instock=false`.

---

## 2. Product decision (agent must confirm with user once)

Pick **one** primary policy; implementation differs:

| Policy | UX | Implementation |
|--------|-----|----------------|
| **P1 – Hard delete** (recommended for “removed from catalog”) | Row gone from DB | Prune on authoritative crawls + optional explicit delete when scrape proves OOS |
| **P2 – Soft hide only** | `instock=false`, search/index filters | Upsert OOS; ensure frontend never shows them; no delete |

README notes Atlas vector index filters on `instock` (`README.md:49`). **P2** already works for search if `instock` is accurate; the bug is **stale `instock=true`** plus **no deletes** when OOS is omitted from the batch.

**Default recommendation for this plan:** **P1** for scrapers that omit OOS from upload; **align IslamicBookstore** with either explicit delete on OOS or continue P2 but fix stale stock via re-fetch (see Phase 4).

---

## 3. Target architecture

### 3.1 Scraper contract (new)

Add to `AbstractBookScraper` in `scraper.py`:

```python
# Set per scraper / per run
can_prune_catalog: bool = False  # this run's upload may delete URLs missing from batch
catalog_mode: Literal["full", "incremental"] = "full"  # optional, for logging/tests
```

**Semantics:**

- `can_prune_catalog=True` ⇒ caller may pass `full_crawl=True` to `upload_books` **only if** this run actually enumerated the store’s intended catalog (not a partial sitemap slice).
- Set on the **instance after `crawl_product_pages` returns** (same pattern as `ShopifyBookStore.can_prune_catalog`).

### 3.2 `main.py` upload gate (replace special case)

**Current:**

```python
full_crawl = last_success is None
if isinstance(scrape, ShopifyBookStore):
    ...
    full_crawl = full_crawl and scrape.can_prune_catalog
```

**Target:**

```python
full_crawl = (last_success is None or getattr(scrape, "force_full_catalog", False)) and scrape.can_prune_catalog
```

Optional: `force_full_catalog` class attribute on stores that always fetch full catalog even when `last_crawl_success` is passed (see store matrix).

Keep `restore_missing_details` only for `ShopifyBookStore` (unchanged).

### 3.3 Optional second path: delete on confirmed OOS

For incremental stores, pruning alone is insufficient if OOS products are never re-scraped. Add **optional** hook:

```python
# upload.py or BookManager method
def delete_urls(self, source: str, urls: list[str]) -> int
```

Call from `main.py` when a scraper returns `scrape.urls_to_delete` (set during crawl) **or** when upload receives books with `instock=False` under P1 (see Phase 4).

Prefer **narrow** deletes over widening `full_crawl` on partial runs.

---

## 4. Store classification matrix

Agent should implement flags per store class. File: create `stores/catalog_policy.py` (or table in plan doc only—prefer a single module for maintainability).

### 4.1 Authoritative full catalog every run → `can_prune_catalog = True` after crawl

These should prune on **every** successful run (not only `last_success is None`):

| Store class | Module(s) | Notes |
|-------------|-----------|--------|
| JSON catalogue | `stores/assubki.py` | Ignores `last_crawl_success` today |
| Full sitemap, no lastmod filter | `stores/irsad.py`, `stores/irfan.py`, `stores/darulhikmah.py`, `stores/tahsilyayinevi.py` | |
| Woo REST full pagination | `stores/wooscraper.py` → MaktabahAlHidayah, DarAlMuttaqin | Returns OOS in batch—see 4.4 |
| Storefront GraphQL full | `stores/shopifyscraper.py` → UmmahSpot | |
| Link crawler (default `crawl_product_pages`) | Ismaeel, AlBadr, Qurtuba, AlBalagh, Salafi, Kastntinya | No incremental in crawl |

**Implementation:** Set `self.can_prune_catalog = True` at end of `crawl_product_pages`, and set `force_full_catalog = True` on class **or** ignore `last_crawl_success` in crawl when product wants always-full (document choice).

### 4.2 Incremental crawl → prune only on authoritative full pass

| Store | Module | Authoritative when |
|-------|--------|---------------------|
| Shopify catalog | `stores/shopifybooks.py` + subclasses | `cutoff is None` AND `authoritative` from `_catalog()` (already) |
| MawlanaBooks | `stores/mawlanabooks.py` | `last_crawl_success is None` |
| Sitemap lastmod | Zakariyya, SifatuSafwa, Osman, Daruliman, IslamicBookstore | `last_crawl_success is None` |
| Woo modified-only | SafinatUlNajat (`woostorescraper.py`) | `last_crawl_success is None` |

**Scheduled full prune:** Document ops: `python main.py --store <x> --ignore-success` on a cadence for each incremental store, **or** implement `StatusManager` field `last_full_prune` + auto `--ignore-success` every N days (optional Phase 5).

### 4.3 Shopify `can_prune_catalog = False` (do not prune on inferred membership)

| Store | Condition |
|-------|-----------|
| MeccaBooks | `tag_fallback_collections` used and token missing / membership non-authoritative |
| ImamGhazali | Same |

**Fix path:** With `SHOPIFY_*_TOKEN` set, full catalog fetch should set `authoritative=True` (verify in `stores/shopifybooks.py:_catalog`). README already says token enables proper behavior.

### 4.4 Upload OOS today (policy fork)

| Store | Current behavior | P1 change |
|-------|------------------|-----------|
| IslamicBookstore | Upserts OOS | Delete URL when `instock=False` after inventory check, **or** stop overriding `add_book` and use prune on full sitemap run |
| MaktabahAlHidayah, DarAlMuttaqin | All products upserted | Filter to in-stock only in upload **or** delete OOS URLs in `upload_books` when `instock=False` |
| UmmahSpot | All products | Same |
| SafinatUlNajat | All target products | Same |

---

## 5. Implementation phases

### Phase 0 – Baseline tests (no behavior change)

**Goal:** Lock current upload/prune behavior before edits.

**Files:**

- `tests/test_shopify_upload.py` — keep green
- Add `tests/test_upload_prune_policy.py`:
  - Mock `BookManager.books`; assert `full_crawl` + `delete_many` called iff flags set
  - Parametrize: `(can_prune_catalog, last_success, expected_full_crawl)`

**Acceptance:** `python -m pytest tests/test_shopify_upload.py tests/test_upload_prune_policy.py -q`

---

### Phase 1 – Centralize prune decision in `main.py`

**Files:** `main.py`, `scraper.py`

**Tasks:**

1. Add `can_prune_catalog = False` on `AbstractBookScraper.__init__`.
2. Replace `isinstance(scrape, ShopifyBookStore)` gate with `getattr(scrape, "can_prune_catalog", False)`.
3. Extend full-crawl trigger:
   - `full_crawl = scrape.can_prune_catalog and (last_success is None or getattr(scrape, "force_full_catalog", False))`
4. Log: `full_crawl`, `can_prune_catalog`, `len(books)`, store name.

**Acceptance:**

- Existing Shopify tests updated if expectations change (non-Shopify full-catalog store with `can_prune_catalog=True` and `force_full_catalog=True` should prune even with `last_crawl_success` set—add one test with a stub scraper).

---

### Phase 2 – Full-catalog scrapers set `can_prune_catalog=True`

**Files:** Listed in §4.1

**Tasks:**

1. At end of each `crawl_product_pages`, set `self.can_prune_catalog = True`.
2. For classes using default `AbstractBookScraper.crawl_product_pages`, set on subclass:

   ```python
   force_full_catalog = True
   ```

   and optionally override `crawl_product_pages` to call `super()`, then `self.can_prune_catalog = True`.

3. **AsSubki, Irsad, Irfan, DarulHikmah, TahsilYayinevi:** explicit `self.can_prune_catalog = True` in their custom crawls.

4. **WooScraper / ShopifyScraper:** These are not subclasses of `AbstractBookScraper`—wrap or add mixin:
   - Either make Woo/Shopify scraper hosts set `can_prune_catalog` on a thin adapter class in `stores/maktabahalhidayah.py` etc., **or** return a namespace from crawl (cleaner: subclass `AbstractBookScraper` delegating to Woo—only if small diff; else set attribute on store instance in `__init__` and set `True` in Woo’s `crawl_product_pages` by attaching to `self` in subclass in each store file).

   **Minimal approach:** In `MaktabahAlHidayah.__init__`, after `super`, set `self.can_prune_catalog = False`; override `crawl_product_pages` to call `super()`, assign `self.can_prune_catalog = True`, return result. Repeat for DarAlMuttaqin, UmmahSpot.

**Acceptance:**

- Manual or test: mock upload, run `--store assubki` with fake status `last_crawl_success` set → `full_crawl=True`.

---

### Phase 3 – Incremental Shopify + watermark stores

**Files:** `stores/shopifybooks.py` (already sets flag), `stores/mawlanabooks.py`, sitemap stores

**Tasks:**

1. **MawlanaBooks:** `can_prune_catalog = (last_crawl_success is None)` after `_collect_products`.
2. **Zakariyya, SifatuSafwa, Osman, Daruliman, IslamicBookstore:** `can_prune_catalog = (last_crawl_success is None)`.
3. **SafinatUlNajat:** same for `woostorescraper` when full product fetch.

4. Document in `README.md`: incremental stores need periodic `python main.py --store <name> --ignore-success` for prune, unless Phase 5 automation added.

**Acceptance:**

- `tests/test_shopify_catalog_stores.py` — still pass
- New test: incremental Mawlana with watermark → `can_prune_catalog False`; without → `True`

---

### Phase 4 – Sold-out detection without full catalog

**Pick based on §2 policy.**

#### Option A – Prune-only (simpler)

No code beyond Phases 1–3 + ops cadence `--ignore-success`. Risk: Shopify stock change without `updated_at` still stale until full pass.

#### Option B – Explicit delete when scrape proves OOS (recommended add-on)

**Files:** `upload.py`, `scraper.py`, selected stores

**Tasks:**

1. `BookManager.delete_by_urls(source, urls)` — single `delete_many` with URL list cap/chunking (mirror `UPSERT_CHUNK`).

2. **`AbstractBookScraper.add_book`:** Do not change default filter yet.

3. **`main.py` after crawl:**

   ```python
   if urls := getattr(scrape, "urls_marked_sold_out", None):
       db.delete_by_urls(scrape.name, urls)
   ```

4. Stores that **skip** OOS in extract but **do** fetch the page (Zakariyya, SifatuSafwa, etc.): in crawl loop, when `instock=False`, append URL to `self.urls_marked_sold_out`.

5. **Shopify incremental:** On full catalog pass (`cutoff is None`), rely on prune; on incremental, optionally query Admin API for inventory—**out of scope** unless user provides Admin tokens.

6. **IslamicBookstore:** In crawl, when final `book.instock` is False, append to `urls_marked_sold_out` (implements P1 while keeping OOS upsert for safety during transition—or remove OOS from upload and rely on delete list only).

**Acceptance:**

- Unit test: crawl fixture OOS → `delete_by_urls` called with that URL; in-stock URL untouched.

---

### Phase 5 – Optional automation

**Files:** `upload.py` (`StatusManager`), `main.py`

- Add `last_full_prune` timestamp per store.
- If `now - last_full_prune > FULL_PRUNE_INTERVAL_DAYS` (env, default 7), pass `last_crawl_success=None` for incremental scrapers once, then update `last_full_prune`.

**Acceptance:** Feature-flagged via env `AUTO_FULL_PRUNE_DAYS=0` (disabled by default).

---

## 6. Testing checklist (agent must run)

| Test | Command / file |
|------|----------------|
| Upload prune policy | `tests/test_upload_prune_policy.py` |
| Shopify upload CLI | `tests/test_shopify_upload.py` |
| Shopify catalog stores | `tests/test_shopify_catalog_stores.py` |
| IslamicBookstore | `tests/test_islamicbookstore.py` + add OOS-delete case if Phase 4 |
| Irsad | `tests/test_irsad.py` |
| Regression suite | `python -m pytest tests/ -q` (network-heavy tests may need markers) |

**Integration smoke (single store, real DB):**

1. Insert a fake book URL for a test source.
2. Run scraper with prune enabled.
3. Confirm document removed.

Use `--no-save` for crawl-only smoke.

---

## 7. Rollout & verification

1. **Deploy order:** Phase 0 → 1 → 2 → 3 → (4 if chosen).
2. **One-store canary:** e.g. `assubki` or `turath` with `--store` and known stale URL.
3. **Watch logs:** `upload_books: ... deleted), full_crawl=True`.
4. **Safety cap:** If log shows `refusing to delete ... > 50%`, treat as partial crawl bug; do not raise ratio without review (`upload.py:24`).
5. **Mecca / Imam Ghazali:** Run with tokens + `--ignore-success` once; confirm `can_prune_catalog True` in logs.

---

## 8. Files touched (summary)

| File | Change |
|------|--------|
| `scraper.py` | `can_prune_catalog`, optional `urls_marked_sold_out`, `force_full_catalog` |
| `main.py` | Generic prune gate, optional delete hook |
| `upload.py` | `delete_by_urls` (Phase 4), optional status fields (Phase 5) |
| `stores/catalog_policy.py` | **New** – documentation-as-code registry (optional but helpful) |
| `stores/*.py` | Set flags per §4 matrix |
| `stores/shopifybooks.py` | Verify `authoritative` + document token requirement |
| `tests/test_upload_prune_policy.py` | **New** |
| `README.md` | Prune behavior, `--ignore-success` schedule, token + delete semantics |

---

## 9. Non-goals / risks

- **Do not** prune on partial sitemap runs with `last_crawl_success` set (would delete valid books).
- **Do not** lower `DELETION_SAFETY_RATIO` without human approval.
- **Admin API** inventory for Shopify incremental stock-only updates: separate project unless tokens exist.
- **Frontend:** If switching IslamicBookstore to hard delete, no frontend change required; if relying on `instock=false`, ensure compare app filters match README.

---

## 10. Agent execution order (copy-paste checklist)

```
[ ] Confirm product policy P1 vs P2 with user (§2)
[ ] Phase 0: tests
[ ] Phase 1: main.py + AbstractBookScraper flags
[ ] Phase 2: full-catalog stores (§4.1)
[ ] Phase 3: incremental stores + README
[ ] Phase 4 (optional): urls_marked_sold_out + delete_by_urls
[ ] Phase 5 (optional): AUTO_FULL_PRUNE_DAYS
[ ] Full pytest + one-store canary log review
[ ] Update README prune section
```

---

## 11. Success criteria

- After a normal run, **full-catalog** stores delete DB URLs that are OOS/delisted and omitted from the scrape batch.
- **Incremental** stores delete stale URLs after `--ignore-success` (or automated Phase 5).
- No store deletes >50% of catalog unless crawl is genuinely that different (safety log only, not silent failure).
- Tests document and enforce `full_crawl` ↔ `can_prune_catalog` coupling for Shopify and non-Shopify stores.

---

## Appendix: scrapers not removing sold-out books (audit summary)

**All 31 `STORE_MAPPING` stores:** no DB deletion on routine incremental runs (`full_crawl=False` after first success).

**Omit OOS from upload (stale in-stock without prune):** Shopify catalog stores (AlHidayaah, Kunuz, Buraq, AbuHanifah, JquBookstore, JarirBooks, MeccaBooks, Turath, WhiteThreadPress, ImamGhazali); default link crawlers (Ismaeel, AlBadr, Qurtuba, AlBalagh, Salafi, Kastntinya); custom `add_book` crawls (Zakariyya, SifatuSafwa, Osman, Daruliman, DarulHikmah, Irfan, TahsilYayinevi, AsSubki, MawlanaBooks); Irsad (skips in extractor).

**Keep OOS rows (`instock=false`), never delete:** IslamicBookstore, MaktabahAlHidayah, DarAlMuttaqin, UmmahSpot, SafinatUlNajat.

**Shopify weak prune:** MeccaBooks, ImamGhazali when `can_prune_catalog` is false (tokenless tag/collection fallback).