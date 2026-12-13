-- Serving layer for the UPI fraud pipeline (PostgreSQL)

CREATE TABLE IF NOT EXISTS transactions (
    txn_id          TEXT PRIMARY KEY,
    event_time      TIMESTAMPTZ NOT NULL,
    user_id         TEXT NOT NULL,
    payer_upi       TEXT,
    payee_upi       TEXT,
    merchant_name   TEXT,
    category        TEXT,
    amount          NUMERIC(12,2),
    city            TEXT,
    state           TEXT,
    device_id       TEXT,
    app             TEXT,
    status          TEXT,
    is_fraud_label  BOOLEAN,      -- ground truth from the simulator, used only for evaluation
    fraud_type      TEXT,
    ingested_at     TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_txn_time ON transactions (event_time);
CREATE INDEX IF NOT EXISTS idx_txn_user ON transactions (user_id, event_time);

CREATE TABLE IF NOT EXISTS fraud_alerts (
    alert_id    TEXT PRIMARY KEY,
    user_id     TEXT NOT NULL,
    rule        TEXT NOT NULL,
    severity    TEXT NOT NULL,
    details     TEXT,
    amount      NUMERIC(14,2),
    alert_time  TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_alert_time ON fraud_alerts (alert_time);

CREATE OR REPLACE VIEW v_txn_per_minute AS
SELECT date_trunc('minute', event_time) AS minute,
       count(*)                          AS txn_count,
       sum(amount)                       AS total_amount
FROM transactions
GROUP BY 1;

CREATE OR REPLACE VIEW v_alerts_by_rule AS
SELECT rule, severity, count(*) AS alerts
FROM fraud_alerts
GROUP BY 1, 2;

-- Detection quality vs simulator ground truth (last hour)
CREATE OR REPLACE VIEW v_detection_summary AS
WITH labelled AS (
    SELECT DISTINCT user_id FROM transactions
    WHERE is_fraud_label AND event_time > now() - interval '1 hour'
), alerted AS (
    SELECT DISTINCT user_id FROM fraud_alerts
    WHERE alert_time > now() - interval '1 hour'
)
SELECT
    (SELECT count(*) FROM labelled)                                            AS fraud_users,
    (SELECT count(*) FROM alerted)                                             AS alerted_users,
    (SELECT count(*) FROM labelled l JOIN alerted a USING (user_id))           AS caught_users,
    round(100.0 * (SELECT count(*) FROM labelled l JOIN alerted a USING (user_id))
          / NULLIF((SELECT count(*) FROM labelled), 0), 1)                     AS recall_pct,
    round(100.0 * (SELECT count(*) FROM labelled l JOIN alerted a USING (user_id))
          / NULLIF((SELECT count(*) FROM alerted), 0), 1)                      AS precision_pct;
