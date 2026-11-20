-- Synthetic fixture for a disposable source database. The fixed version of the
-- seed is part of each ID. Load once and keep the source outbox for CDC tests.
\set ON_ERROR_STOP on
BEGIN;
DO $$
BEGIN
  IF EXISTS (SELECT FROM commerce.tenants) THEN
    RAISE EXCEPTION 'The evaluation dataset requires an empty source database';
  END IF;
END
$$;

CREATE FUNCTION pg_temp.fixture_id(kind text, tenant int, number int) RETURNS uuid
LANGUAGE sql IMMUTABLE STRICT AS $$
  SELECT md5('legacy-to-ai-fixture-v1:' || kind || ':' || tenant || ':' || number)::uuid
$$;

INSERT INTO commerce.tenants(id,name)
SELECT pg_temp.fixture_id('tenant',t,0),'Tienda sintética ' || t
FROM generate_series(1,2) t;

INSERT INTO commerce.customers(id,tenant_id,name,email,version)
SELECT pg_temp.fixture_id('customer',t,n),pg_temp.fixture_id('tenant',t,0),
       'Cliente sintético ' || n,t || '-' || n || '@example.test',1
FROM generate_series(1,2) t CROSS JOIN generate_series(1,500) n;

INSERT INTO commerce.products(id,tenant_id,sku,name,description,price,stock,version)
SELECT pg_temp.fixture_id('product',t,n),pg_temp.fixture_id('tenant',t,0),
       'BENCH-' || t || '-' || n,categories[1+((n-1)%10)] || ' ' || n,
       'Catálogo sintético de evaluación. Modelo ' || n,
       (100 + (n*127 % 100000))::numeric/100,100 + n%100,1
FROM generate_series(1,2) t CROSS JOIN generate_series(1,5000) n
CROSS JOIN (SELECT ARRAY['Linterna','Auriculares','Cafetera','Monitor','Tienda de campaña',
                         'Bicicleta','Camiseta','Teclado','Mochila','Purificador'] categories) c;

INSERT INTO commerce.orders(id,tenant_id,customer_id,status,version,total)
SELECT pg_temp.fixture_id('order',t,n),pg_temp.fixture_id('tenant',t,0),
       pg_temp.fixture_id('customer',t,1+((n*107)%500)),
       (ARRAY['CREATED','CONFIRMED','SHIPPED','DELIVERED'])[1+((n-1)%4)],1,p.price*(1+(n%3))
FROM generate_series(1,2) t CROSS JOIN generate_series(1,25000) n
JOIN commerce.products p ON p.id=pg_temp.fixture_id('product',t,1+((n*1297)%5000));

INSERT INTO commerce.order_lines(id,order_id,product_id,product_name,unit_price,quantity)
SELECT pg_temp.fixture_id('line',t,n),pg_temp.fixture_id('order',t,n),p.id,p.name,p.price,1+(n%3)
FROM generate_series(1,2) t CROSS JOIN generate_series(1,25000) n
JOIN commerce.products p ON p.id=pg_temp.fixture_id('product',t,1+((n*1297)%5000));

WITH snapshots AS (
  SELECT *,md5('legacy-to-ai-fixture-v1:event:' || aggregate_id)::uuid event_id
  FROM commerce.analytics_current
)
INSERT INTO commerce.outbox(id,aggregatetype,aggregateid,type,payload)
SELECT event_id,aggregate_type,tenant_id || ':' || aggregate_type || ':' || aggregate_id,
       aggregate_type || '.created',jsonb_build_object(
         'event_id',event_id,'tenant_id',tenant_id,'aggregate_type',aggregate_type,'aggregate_id',aggregate_id,
         'aggregate_version',aggregate_version,'event_type',aggregate_type || '.created','schema_version',2,
         'occurred_at','2026-01-01T00:00:00Z','analytics',analytics)
FROM snapshots;
COMMIT;

SELECT count(*) AS tenants FROM commerce.tenants;
SELECT count(*) AS customers FROM commerce.customers;
SELECT count(*) AS products FROM commerce.products;
SELECT count(*) AS orders FROM commerce.orders;
SELECT count(*) AS outbox_events FROM commerce.outbox;
