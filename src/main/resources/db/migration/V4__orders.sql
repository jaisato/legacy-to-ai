CREATE TABLE commerce.orders (
 id uuid PRIMARY KEY, tenant_id uuid NOT NULL REFERENCES commerce.tenants(id),
 customer_id uuid NOT NULL, status text NOT NULL CHECK(status IN ('CREATED','CONFIRMED','SHIPPED','DELIVERED','CANCELLED')),
 version bigint NOT NULL CHECK(version>0), total numeric(16,2) NOT NULL CHECK(total>=0),
 FOREIGN KEY(tenant_id,customer_id) REFERENCES commerce.customers(tenant_id,id), UNIQUE(tenant_id,id)
);
CREATE TABLE commerce.order_lines (
 id uuid PRIMARY KEY, order_id uuid NOT NULL REFERENCES commerce.orders(id),
 product_id uuid NOT NULL REFERENCES commerce.products(id), product_name text NOT NULL,
 unit_price numeric(14,2) NOT NULL, quantity integer NOT NULL CHECK(quantity>0), UNIQUE(order_id,product_id)
);

CREATE INDEX orders_customer ON commerce.orders(tenant_id,customer_id);
