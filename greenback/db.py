from __future__ import annotations

import sqlite3
from pathlib import Path

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS buyers (
  id TEXT PRIMARY KEY,
  purchase_id TEXT UNIQUE,
  company TEXT NOT NULL,
  payload TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS offers (
  id TEXT PRIMARY KEY,
  seller TEXT NOT NULL,
  route TEXT NOT NULL,
  window_id TEXT NOT NULL,
  start TEXT,
  end TEXT,
  kwh INTEGER NOT NULL,
  cents_per_kwh INTEGER NOT NULL,
  kind TEXT NOT NULL,
  expires TEXT NOT NULL,
  payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_offers_window ON offers(window_id, route);

CREATE TABLE IF NOT EXISTS route_limits (
  id TEXT PRIMARY KEY,
  route TEXT NOT NULL,
  revision INTEGER NOT NULL,
  reported TEXT NOT NULL,
  windows TEXT NOT NULL,
  cents_per_kwh INTEGER NOT NULL DEFAULT 0,
  impacted TEXT NOT NULL DEFAULT '[]',
  payload TEXT NOT NULL,
  stale INTEGER NOT NULL DEFAULT 0,
  applied_at TEXT NOT NULL,
  UNIQUE(route, revision)
);
CREATE INDEX IF NOT EXISTS idx_limits_route_rev ON route_limits(route, revision);

CREATE TABLE IF NOT EXISTS plans (
  id TEXT PRIMARY KEY,
  buyer_id TEXT NOT NULL,
  purchase_id TEXT,
  kind TEXT NOT NULL DEFAULT 'plan',
  status TEXT NOT NULL,
  hold INTEGER NOT NULL DEFAULT 1,
  expires_at TEXT,
  basis_token TEXT NOT NULL,
  evaluation TEXT NOT NULL,
  idempotency_key TEXT UNIQUE,
  created_by TEXT,
  confirmed_by TEXT,
  confirmation_id TEXT,
  confirmed_at TEXT,
  row_version INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_plans_buyer ON plans(buyer_id, status);

CREATE TABLE IF NOT EXISTS plan_legs (
  plan_id TEXT NOT NULL REFERENCES plans(id) ON DELETE CASCADE,
  seq INTEGER NOT NULL,
  leg_id TEXT NOT NULL UNIQUE,
  offer_id TEXT,
  route TEXT NOT NULL,
  window_id TEXT NOT NULL,
  start TEXT,
  end TEXT,
  qty INTEGER NOT NULL,
  energy_cents INTEGER NOT NULL,
  route_fee_cents INTEGER NOT NULL,
  unit_total_cents INTEGER NOT NULL,
  line_total_cents INTEGER NOT NULL,
  price_basis TEXT NOT NULL,
  takeover_leg_id TEXT,
  takeover_qty INTEGER,
  PRIMARY KEY(plan_id, seq)
);

CREATE TABLE IF NOT EXISTS confirmations (
  id TEXT PRIMARY KEY,
  plan_id TEXT NOT NULL,
  buyer_id TEXT NOT NULL,
  customer_key TEXT,
  basis_token TEXT NOT NULL,
  authorization TEXT NOT NULL,
  delta_cents INTEGER NOT NULL DEFAULT 0,
  payload TEXT NOT NULL,
  idempotency_key TEXT UNIQUE,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS channel_requests (
  id TEXT PRIMARY KEY,
  remote_path TEXT NOT NULL UNIQUE,
  action TEXT NOT NULL,
  body TEXT NOT NULL,
  status TEXT NOT NULL,
  http_status INTEGER,
  response TEXT,
  error TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  last_polled_at TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_requests_status ON channel_requests(status);

CREATE TABLE IF NOT EXISTS reservation_legs (
  leg_id TEXT PRIMARY KEY,
  buyer_id TEXT NOT NULL,
  purchase_id TEXT,
  plan_id TEXT,
  rebook_id TEXT,
  request_id TEXT,
  release_request_id TEXT,
  offer_id TEXT,
  route TEXT NOT NULL,
  window_id TEXT NOT NULL,
  start TEXT,
  end TEXT,
  qty INTEGER NOT NULL,
  status TEXT NOT NULL,
  occupies INTEGER NOT NULL DEFAULT 1,
  external_reservation_id TEXT,
  predecessor_leg_id TEXT,
  takeover_qty INTEGER,
  price_basis TEXT NOT NULL DEFAULT '{}',
  status_detail TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  resolved_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_legs_offer ON reservation_legs(offer_id, occupies);
CREATE INDEX IF NOT EXISTS idx_legs_route ON reservation_legs(route, window_id, occupies);
CREATE INDEX IF NOT EXISTS idx_legs_buyer ON reservation_legs(buyer_id, status);
CREATE INDEX IF NOT EXISTS idx_legs_rebook ON reservation_legs(rebook_id);

CREATE TABLE IF NOT EXISTS commitments (
  id TEXT PRIMARY KEY,
  buyer_id TEXT NOT NULL,
  purchase_id TEXT,
  plan_id TEXT,
  rebook_id TEXT,
  leg_id TEXT NOT NULL UNIQUE,
  offer_id TEXT,
  seller TEXT,
  route TEXT NOT NULL,
  window_id TEXT NOT NULL,
  start TEXT,
  end TEXT,
  original_qty INTEGER NOT NULL,
  qty INTEGER NOT NULL,
  green_qty INTEGER NOT NULL DEFAULT 0,
  unit_total_cents INTEGER NOT NULL,
  total_cents INTEGER NOT NULL,
  price_basis TEXT NOT NULL,
  predecessor_id TEXT,
  successor_id TEXT,
  status TEXT NOT NULL,
  source TEXT NOT NULL DEFAULT 'new',
  confirmed_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_commit_delivery ON commitments(window_id, status);
CREATE INDEX IF NOT EXISTS idx_commit_buyer ON commitments(buyer_id, status);

CREATE TABLE IF NOT EXISTS commitment_lineage (
  predecessor_id TEXT NOT NULL,
  successor_id TEXT NOT NULL,
  qty INTEGER NOT NULL,
  basis TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL,
  PRIMARY KEY(predecessor_id, successor_id)
);

CREATE TABLE IF NOT EXISTS rebooks (
  id TEXT PRIMARY KEY,
  buyer_id TEXT NOT NULL,
  purchase_id TEXT,
  plan_id TEXT NOT NULL UNIQUE,
  reserve_request_id TEXT,
  release_request_id TEXT,
  status TEXT NOT NULL,
  authorization TEXT NOT NULL,
  delta_cents INTEGER NOT NULL DEFAULT 0,
  basis_token TEXT NOT NULL,
  cancel_requested INTEGER NOT NULL DEFAULT 0,
  row_version INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS takeovers (
  rebook_id TEXT NOT NULL,
  predecessor_leg_id TEXT NOT NULL,
  qty INTEGER NOT NULL,
  PRIMARY KEY(rebook_id, predecessor_leg_id)
);

CREATE TABLE IF NOT EXISTS audit_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  at TEXT NOT NULL,
  actor TEXT,
  type TEXT NOT NULL,
  aggregate_type TEXT,
  aggregate_id TEXT,
  payload TEXT NOT NULL
);
"""


def connect(database: str | Path = ":memory:") -> sqlite3.Connection:
    if database != ":memory:":
        path = Path(database)
        path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(
        str(database), timeout=30, check_same_thread=False, isolation_level=None
    )
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA busy_timeout=30000")
    db.execute("PRAGMA foreign_keys=ON")
    return db


def init_db(db: sqlite3.Connection) -> None:
    db.executescript(SCHEMA)
    db.execute(
        "INSERT OR IGNORE INTO meta(key,value) VALUES('schema_version','1')"
    )
    db.commit()
