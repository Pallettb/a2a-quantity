import json
from typing import List, Dict, Optional

import psycopg2

from .db import get_conn


def enqueue(job_type: str, asin: Optional[str], priority: int = 100, payload: Optional[dict] = None, dedupe_open: bool = False):
    payload = payload or {}
    with get_conn() as conn:
        with conn.cursor() as cur:
            if dedupe_open and asin:
                cur.execute(
                    """
                    SELECT id FROM scan_jobs
                    WHERE job_type=%s AND asin=%s AND status IN ('queued','processing')
                    ORDER BY id DESC LIMIT 1
                    """,
                    (job_type, asin),
                )
                if cur.fetchone():
                    return
            try:
                cur.execute(
                    "INSERT INTO scan_jobs(job_type, asin, priority, payload) VALUES (%s,%s,%s,%s::jsonb)",
                    (job_type, asin, priority, json.dumps(payload)),
                )
            except psycopg2.IntegrityError:
                if dedupe_open and asin:
                    conn.rollback()
                    return
                raise


def claim_jobs(
    worker_id: str,
    job_types: List[str],
    limit: int = 20,
    shard_index: Optional[int] = None,
    shard_total: Optional[int] = None,
) -> List[Dict]:
    with get_conn() as conn:
        with conn.cursor() as cur:
            use_shard = shard_index is not None and shard_total is not None and int(shard_total) > 0
            if use_shard:
                cur.execute(
                    """
                    WITH picked AS (
                      SELECT id
                      FROM scan_jobs
                      WHERE status='queued'
                        AND available_at <= now()
                        AND job_type = ANY(%s)
                        AND asin IS NOT NULL
                        AND mod(((hashtext(asin)::bigint) & 2147483647), %s) = %s
                      ORDER BY priority ASC, id ASC
                      FOR UPDATE SKIP LOCKED
                      LIMIT %s
                    )
                    UPDATE scan_jobs j
                    SET status='processing', locked_by=%s, locked_at=now(), attempts=j.attempts+1
                    FROM picked
                    WHERE j.id = picked.id
                    RETURNING j.id, j.job_type, j.asin, j.payload, j.attempts
                    """,
                    (job_types, int(shard_total), int(shard_index), limit, worker_id),
                )
            else:
                cur.execute(
                    """
                    WITH picked AS (
                      SELECT id
                      FROM scan_jobs
                      WHERE status='queued'
                        AND available_at <= now()
                        AND job_type = ANY(%s)
                      ORDER BY priority ASC, id ASC
                      FOR UPDATE SKIP LOCKED
                      LIMIT %s
                    )
                    UPDATE scan_jobs j
                    SET status='processing', locked_by=%s, locked_at=now(), attempts=j.attempts+1
                    FROM picked
                    WHERE j.id = picked.id
                    RETURNING j.id, j.job_type, j.asin, j.payload, j.attempts
                    """,
                    (job_types, limit, worker_id),
                )
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in rows]


def mark_done(job_id: int):
    from .db import execute
    execute("DELETE FROM scan_jobs WHERE id=%s", (job_id,))


def mark_done_many(job_ids: List[int]):
    if not job_ids:
        return
    from .db import execute
    execute("DELETE FROM scan_jobs WHERE id = ANY(%s)", (job_ids,))


def mark_retry(job_id: int, error: str, delay_sec: int):
    from .db import execute
    execute(
        """
        UPDATE scan_jobs SET status='queued', error_last=%s,
        available_at = now() + (%s || ' seconds')::interval,
        locked_by=NULL, locked_at=NULL
        WHERE id=%s
        """,
        (error[:2000], delay_sec, job_id),
    )