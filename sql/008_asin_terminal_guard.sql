BEGIN;

CREATE TABLE IF NOT EXISTS asin_terminal (
  asin TEXT PRIMARY KEY,
  outcome TEXT NOT NULL,
  reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
  meta JSONB NOT NULL DEFAULT '{}'::jsonb,
  decided_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_asin_terminal_outcome ON asin_terminal(outcome, decided_at DESC);

COMMIT;
