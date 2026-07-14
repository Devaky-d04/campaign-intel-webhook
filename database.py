"""
Database layer for the Brevo webhook receiver.
Handles the connection to PostgreSQL and creation of the storage table.
"""
import os
import psycopg2
import psycopg2.extras
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv

load_dotenv()

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": os.getenv("DB_PORT", "5432"),
    "dbname": os.getenv("DB_NAME", "campaign_intel"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", ""),
}

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS brevo_clicks (
    id SERIAL PRIMARY KEY,
    event_type TEXT NOT NULL,
    message_id TEXT,
    contact_email TEXT,
    campaign_id TEXT,
    clicked_url TEXT,
    event_timestamp TIMESTAMPTZ,
    raw_payload JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""


def get_connection():
    """Open a fresh connection. Simple and safe for low-volume webhook traffic;
    swap for a connection pool (e.g. psycopg2.pool) if click volume grows."""
    return psycopg2.connect(**DB_CONFIG)


def init_db():
    """Create the brevo_clicks table if it doesn't exist yet. Call once at startup."""
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL)
        conn.commit()
    finally:
        conn.close()


def insert_click(event_type, message_id, contact_email, campaign_id,
                  clicked_url, event_timestamp, raw_payload):
    """Insert one Brevo click event into PostgreSQL."""
    conn = get_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                INSERT INTO brevo_clicks
                    (event_type, message_id, contact_email, campaign_id,
                     clicked_url, event_timestamp, raw_payload)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                RETURNING id;
                """,
                (event_type, message_id, contact_email, campaign_id,
                 clicked_url, event_timestamp, psycopg2.extras.Json(raw_payload)),
            )
            row = cur.fetchone()
        conn.commit()
        return row["id"]
    finally:
        conn.close()
