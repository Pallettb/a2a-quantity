#!/usr/bin/env python3
from pathlib import Path
import sys
sys.path.append(str(Path(__file__).resolve().parents[1]))
from core.db import get_conn
from core.logging_utils import configure_logging

log = configure_logging('bootstrap')


def main():
    sql_path = Path(__file__).resolve().parents[1] / 'sql' / '001_pipeline_schema.sql'
    sql = sql_path.read_text(encoding='utf-8')
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
    log.info('Schema applied')

if __name__ == '__main__':
    main()
