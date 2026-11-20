"""Read-only PostgreSQL metrics. Never emit rows, credentials or exception details."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import os

import psycopg

QUERY = """
SELECT
  (SELECT count(*) FROM analytics.events e
   WHERE NOT EXISTS (
     SELECT FROM analytics.batch_items i JOIN analytics.batches b ON b.id=i.batch_id
     WHERE i.event_id=e.event_id AND b.state='published')),
  (SELECT count(*) FROM analytics.receipts WHERE disposition='quarantined'),
  (SELECT coalesce(extract(epoch FROM now()-min(received_at)),0) FROM analytics.events e
   WHERE NOT EXISTS (
     SELECT FROM analytics.batch_items i JOIN analytics.batches b ON b.id=i.batch_id
     WHERE i.event_id=e.event_id AND b.state='published')),
  (SELECT percentile_cont(.95) WITHIN GROUP (ORDER BY extract(epoch FROM b.published_at-e.occurred_at))
   FROM analytics.batches b JOIN analytics.batch_items i ON i.batch_id=b.id
   JOIN analytics.events e ON e.event_id=i.event_id
   WHERE b.published_at >= now()-interval '5 minutes' AND e.occurred_at<=b.published_at
     AND e.event_type NOT LIKE '%.snapshot')
"""
METRICS = ("pending", "quarantined", "pending_age_seconds", "freshness_p95_seconds")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        try:
            with psycopg.connect(connect_timeout=2, options=os.environ.get("PGOPTIONS")) as db:
                row = db.execute(QUERY).fetchone()
            samples = "".join(
                f"# TYPE legacy_analytics_{name} gauge\n"
                f"legacy_analytics_{name} {value if value is not None else 'NaN'}\n"
                for name, value in zip(METRICS, row, strict=True)
            ).encode()
        except psycopg.Error:
            self.send_error(503, "Analytics metrics unavailable")
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(samples)))
        self.end_headers()
        self.wfile.write(samples)


if __name__ == "__main__":
    HTTPServer(("", 9108), Handler).serve_forever()
