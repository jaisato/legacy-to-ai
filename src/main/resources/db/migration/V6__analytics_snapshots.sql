-- Ordinary business changes still have one outbox event per aggregate version.
-- Explicit baselines have immutable execution identity and never change business versions.
DROP INDEX commerce.outbox_aggregate_version;
CREATE UNIQUE INDEX outbox_aggregate_version ON commerce.outbox(aggregateid, ((payload->>'aggregate_version')::bigint))
 WHERE type NOT IN ('customer.snapshot','product.snapshot','order.snapshot');
CREATE TABLE commerce.analytics_baselines (
 id uuid PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 summary jsonb NOT NULL
);
CREATE VIEW commerce.analytics_current AS
 SELECT tenant_id,'customer'::text AS aggregate_type,id AS aggregate_id,version AS aggregate_version,
   jsonb_build_object('deleted',deleted) AS analytics FROM commerce.customers
 UNION ALL
 SELECT tenant_id,'product',id,version,
   jsonb_build_object('deleted',deleted,'currency','EUR','price',price::text,'stock',stock)
 FROM commerce.products
 UNION ALL
 SELECT o.tenant_id,'order',o.id,o.version,
   jsonb_build_object('deleted',false,'currency','EUR','total',o.total::text,'status',o.status,
     'line_count',l.line_count,'total_quantity',l.total_quantity)
 FROM commerce.orders o CROSS JOIN LATERAL (
   SELECT count(*) AS line_count,COALESCE(sum(quantity),0) AS total_quantity
   FROM commerce.order_lines WHERE order_id=o.id
 ) l;
REVOKE UPDATE,DELETE ON commerce.analytics_baselines FROM legacy_app;
REVOKE INSERT,UPDATE,DELETE ON commerce.analytics_current FROM legacy_app;
