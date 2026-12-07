# book-scraper

Scrapers for Islamic bookstores, plus post-scrape author enrichment (Claude Haiku) and semantic-search embeddings (Voyage).

## Setup

```bash
pip install -r requirements.txt
```

Required env (see `.env`):

- `MONGODB_URI` (via `mongourl.txt` in this repo's legacy path).
- `ANTHROPIC_API_KEY` — for the optional `--enrich` author pass.
- `VOYAGE_API_KEY` — for semantic-search embeddings. If unset, crawls still work; books just get uploaded without vectors and the frontend falls back to keyword-only search.
- `VOYAGE_MODEL` — optional override (default `voyage-4-large`, 1024-dim).

## Running

```bash
python main.py                                 # all scrapers
python main.py --store maktabahalhidayah       # one store
python main.py --store ... --enrich            # + author enrichment batch
```

### Shopify catalogs

The `abuhanifah`, `alhidaayah`, `buraq`, `imamghazali`, `jarirbooks`, `jqubookstore`, `kunuz`, `meccabooks`, `turath`, and `whitethreadpress` adapters read the [Storefront API](https://shopify.dev/docs/api/storefront/2026-10). No token is required for public catalog data. These adapters do not fetch storefront homepages or HTML product pages. Prices come from variant offers; incremental runs use Shopify's `updatedAt`.

To include tags and storefront-readable `custom.author` / `custom.publisher` text metafields, set `SHOPIFY_<STORE>_TOKEN` to that merchant's **public Storefront access token** (for example `SHOPIFY_MECCABOOKS_TOKEN`). Do not supply an Admin API token. Without a token, authors or publishers can be missing. Mecca uses known book types plus the shop's public `books` collection. Imam Ghazali stays within `store` and excludes the `online-courses` and `igp-member-courses` collections. These two tokenless runs upsert books but never delete missing URLs based on inferred classification.

After adding a token, run `python main.py --store <store> --ignore-success` to refresh metadata on unchanged books and to prune URLs that are no longer in an authoritative catalog. That command writes to the database. For a database-free smoke test, call the adapter directly:

```bash
python -c 'import asyncio; from stores.turath import TurathPublishing; print(len(asyncio.run(TurathPublishing().crawl_product_pages())))'
```

## Sold-out and delisted books

A crawl that enumerated the store's catalog deletes database rows whose URLs were not in the in-stock batch. If that would remove more than half the store, deletion is skipped (`DELETION_SAFETY_RATIO` in `upload.py`). A URL that was fetched and found sold out is deleted even when the rest of the crawl was incremental, and that delete is not subject to the half-catalog cap.

Stores that read the whole catalog on every run prune every successful run. Incremental stores (Shopify `updatedAt`, sitemap `lastmod`, Mawlana Books, Safinat Ul-Najat) prune missing URLs only when there is no watermark: the first run, `--ignore-success`, or an automatic full pass.

`AUTO_FULL_PRUNE_DAYS` defaults to `0`, which disables the automatic pass. Set it to `7` to ignore `last_crawl_success` once that many days have passed since `last_full_prune`. With the variable left at `0`, schedule a full pass yourself:

```bash
python main.py --store zakariyya --ignore-success
```

Mecca Books and Imam Ghazali do not treat a tokenless collection guess as proof a missing URL was delisted. Set `SHOPIFY_MECCABOOKS_TOKEN` or `SHOPIFY_IMAMGHAZALI_TOKEN`, then run `--ignore-success` for that store. The log line `full_crawl=True` is the prune. `can_prune_catalog=False` means this run will not delete missing URLs.

## Semantic search embeddings

Every book gets a Voyage embedding over `title` (or `title\nauthor` when an author is known) during upload. Vectors are cached in a MongoDB `embedding_cache` collection keyed by `sha256(model|text)` so identical titles across stores and re-crawls cost zero API calls.

One-off backfill for existing books:

```bash
python backfill_embeddings.py                  # all books missing vectors
python backfill_embeddings.py --limit 500      # smoke test
```

The matching Atlas Vector Search index definition (`vector_index`, 1024-dim cosine, filter fields `source` + `instock`) is documented in `Islamic-Book-Compare/README.md`.

## Search normalization

`titleNormalized`, `authorNormalized`, `authorArabicNormalized` and `publisherNormalized` are written at upload time by `normalize.py` (`sanitize_arabic_text`). It is a port of `normalizeText` in the frontend (`Islamic-Book-Compare/src/lib/server/search/normalize.ts`): the two must stay byte-identical, and both repos test the same case table (`tests/test_normalize.py` here, `normalize.test.ts` there). Change one, change the other.

After changing the normalizer, recompute existing rows (idempotent, resumable, does not touch embeddings):

```bash
python backfill_normalized.py --dry-run      # how many rows would change
python backfill_normalized.py                # log line per batch includes last_id
python backfill_normalized.py --start-after <last_id>   # resume an interrupted run
```

Run the tests with `python -m pytest tests/test_normalize.py`.
