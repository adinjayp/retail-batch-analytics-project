"""
File Watcher
Monitors a landing zone for new CSV/Excel files and auto-loads them into PostgreSQL.
Works both locally and inside Docker.
"""

import os
import sys
import time
import logging
from pathlib import Path

from watchdog.observers.polling import PollingObserver
from watchdog.events import FileSystemEventHandler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from file_loader import FileLoader

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("file_watcher")

WATCH_DIR = os.environ.get("WATCH_DIR", os.path.join(os.path.dirname(__file__), "..", "data", "landing"))
POLL_INTERVAL = int(os.environ.get("POLL_INTERVAL", 10))

FILE_TABLE_MAP = {
    "orders": "raw.orders",
    "customers": "raw.customers",
    "products": "raw.products",
    "order_items": "raw.order_items",
}

SUPPORTED_EXTENSIONS = {".csv", ".xlsx", ".xls", ".tsv"}


def resolve_target_table(filename):
    name_lower = filename.lower()
    for pattern, table in FILE_TABLE_MAP.items():
        if pattern in name_lower:
            return table
    return None


class NewFileHandler(FileSystemEventHandler):
    def __init__(self):
        self.loader = FileLoader()

    def on_created(self, event):
        if event.is_directory:
            return
        filepath = Path(event.src_path)
        if filepath.suffix.lower() not in SUPPORTED_EXTENSIONS:
            return
        self._wait_for_stable(filepath)
        target_table = resolve_target_table(filepath.name)
        if not target_table:
            logger.warning(f"Unknown file pattern: {filepath.name}")
            return
        logger.info(f"New file: {filepath.name} -> {target_table}")
        try:
            result = self.loader.load_file(str(filepath), target_table)
            logger.info(f"Result: {result}")
        except Exception as e:
            logger.error(f"Failed: {filepath.name} - {e}")

    def _wait_for_stable(self, filepath, checks=3, interval=1.0):
        prev_size = -1
        stable = 0
        while stable < checks:
            try:
                size = filepath.stat().st_size
            except FileNotFoundError:
                return
            if size == prev_size:
                stable += 1
            else:
                stable = 0
            prev_size = size
            time.sleep(interval)


def scan_existing_files(handler):
    landing = Path(WATCH_DIR).resolve()
    if not landing.exists():
        landing.mkdir(parents=True, exist_ok=True)
        return
    existing = [f for f in landing.iterdir() if f.is_file() and f.suffix.lower() in SUPPORTED_EXTENSIONS]
    if existing:
        logger.info(f"Found {len(existing)} existing file(s)")
        for filepath in sorted(existing):
            target_table = resolve_target_table(filepath.name)
            if target_table:
                try:
                    result = handler.loader.load_file(str(filepath), target_table)
                    logger.info(f"Loaded: {filepath.name} -> {result}")
                except Exception as e:
                    logger.error(f"Failed: {filepath.name} - {e}")


def main():
    watch_path = str(Path(WATCH_DIR).resolve())
    logger.info(f"Watching: {watch_path}")
    logger.info(f"Poll interval: {POLL_INTERVAL}s")

    handler = NewFileHandler()
    scan_existing_files(handler)

    observer = PollingObserver(timeout=POLL_INTERVAL)
    observer.schedule(handler, watch_path, recursive=False)
    observer.start()

    logger.info("Watcher running - drop files into the landing zone")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Stopping...")
        observer.stop()
    observer.join()


if __name__ == "__main__":
    main()
