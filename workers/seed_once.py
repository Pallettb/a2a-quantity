#!/usr/bin/env python3
from pathlib import Path
import sys
sys.path.append(str(Path(__file__).resolve().parents[1]))
from core.repos import seed_from_existing_scraper_tables, enqueue_new_asins_for_scans
from core.logging_utils import configure_logging

log = configure_logging('seed_once')

if __name__ == '__main__':
    seed_from_existing_scraper_tables()
    enqueue_new_asins_for_scans(5000)
    log.info('seed complete')
