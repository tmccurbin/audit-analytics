CREATE TABLE IF NOT EXISTS audit_events (
  event_id        uuid        PRIMARY KEY,
  organization_id text        NOT NULL,
  actor_id        text,
  action          text        NOT NULL,
  resource_type   text        NOT NULL,
  resource_id     text,
  result          text        NOT NULL,
  ip_address      text,
  user_agent      text,
  request_id      text,
  metadata        jsonb,
  created_at      timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS audit_events_org_created_idx
  ON audit_events (organization_id, created_at DESC);
