"""Sample-crawl stores without touching the database, then quality-check them.

usage: python qa/run.py [--budget SECONDS] [--no-check] [store_key ...]
       (no keys = every store in main.STORE_MAPPING)

Shopify-hosted and Salla stores each run in one sequential lane, since both
platforms rate-limit per client IP across shops; the rest run in parallel.
Results: qa/out/<store>.json (+ .err logs), then qa/report/<store>.json and a
one-line summary per store from qa/check.py.
"""
import argparse
import os
import subprocess
import sys
import threading
import types
from concurrent.futures import ThreadPoolExecutor

QA = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(QA)
sys.path.insert(0, REPO)
os.chdir(REPO)
sys.modules["upload"] = types.SimpleNamespace(BookManager=None, StatusManager=None)
sys.modules["enrich_authors"] = types.ModuleType("enrich_authors")
import main  # noqa: E402
from check import SHOPIFY  # noqa: E402

SALLA = {"suotuor", "alrawy", "bookshelvess", "alkutubiyeen", "alminhaj", "daralhadarah"}


def run_store(key, out_dir, budget):
    with open(os.path.join(out_dir, f"{key}.err"), "w") as err:
        subprocess.run(
            [sys.executable, os.path.join(QA, "crawl_one.py"), key,
             os.path.join(out_dir, f"{key}.json"), str(budget)],
            stderr=err, stdout=subprocess.DEVNULL, cwd=REPO,
        )
    print("crawled", key, flush=True)


def main_cli():
    parser = argparse.ArgumentParser()
    parser.add_argument("stores", nargs="*")
    parser.add_argument("--budget", type=int, default=1500)
    parser.add_argument("--no-check", action="store_true")
    args = parser.parse_args()
    keys = args.stores or list(main.STORE_MAPPING)
    out_dir = os.path.join(QA, "out")
    os.makedirs(out_dir, exist_ok=True)

    lanes = [[k for k in keys if k in SHOPIFY], [k for k in keys if k in SALLA]]
    parallel = [k for k in keys if k not in SHOPIFY and k not in SALLA]
    threads = [
        threading.Thread(target=lambda lane=lane: [run_store(k, out_dir, args.budget) for k in lane])
        for lane in lanes
    ]
    for t in threads:
        t.start()
    with ThreadPoolExecutor(10) as pool:
        list(pool.map(lambda k: run_store(k, out_dir, args.budget), parallel))
    for t in threads:
        t.join()

    if not args.no_check:
        subprocess.run([sys.executable, os.path.join(QA, "check.py"), *keys], cwd=REPO)


if __name__ == "__main__":
    main_cli()
