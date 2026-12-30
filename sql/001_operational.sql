CREATE SCHEMA shopnova;
SET search_path TO shopnova, public;

CREATE TABLE customers (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL CHECK (length(trim(name)) BETWEEN 1 AND 120),
    email text NOT NULL UNIQUE CHECK (email = lower(email) AND email ~ '^[^[:space:]@]+@[^[:space:]@]+\.[^[:space:]@]+$'),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE products (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku text NOT NULL UNIQUE CHECK (length(trim(sku)) BETWEEN 1 AND 64),
    name text NOT NULL CHECK (length(trim(name)) BETWEEN 1 AND 120),
    price numeric(12,2) NOT NULL CHECK (price > 0),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE orders (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id bigint NOT NULL REFERENCES customers(id),
    status text NOT NULL DEFAULT 'created' CHECK (status IN ('created','paid','shipped','cancelled','refunded')),
    currency text NOT NULL DEFAULT 'USD' CHECK (currency = 'USD'),
    request_key uuid NOT NULL UNIQUE,
    request_fingerprint text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE order_items (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id bigint NOT NULL REFERENCES orders(id),
    product_id bigint NOT NULL REFERENCES products(id),
    quantity integer NOT NULL CHECK (quantity BETWEEN 1 AND 1000),
    unit_price numeric(12,2) NOT NULL CHECK (unit_price > 0),
    line_total numeric(16,2) GENERATED ALWAYS AS (quantity * unit_price) STORED,
    UNIQUE(order_id, product_id)
);
CREATE TABLE order_status_history (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id bigint NOT NULL REFERENCES orders(id),
    from_status text,
    to_status text NOT NULL,
    changed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX orders_customer_idx ON orders(customer_id);
CREATE INDEX orders_recent_idx ON orders(created_at DESC, id DESC);
CREATE INDEX order_items_product_idx ON order_items(product_id);
CREATE INDEX history_order_idx ON order_status_history(order_id, id);

CREATE FUNCTION validate_order_status() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.status <> 'created' THEN
            RAISE EXCEPTION 'Orders must start as created' USING ERRCODE = '23514';
        END IF;
    ELSE
        IF NEW.status IS DISTINCT FROM OLD.status AND NOT (
            (OLD.status = 'created' AND NEW.status IN ('paid', 'cancelled')) OR
            (OLD.status = 'paid' AND NEW.status IN ('shipped', 'refunded')) OR
            (OLD.status = 'shipped' AND NEW.status = 'refunded')
        ) THEN
            RAISE EXCEPTION 'Invalid order transition: % -> %', OLD.status, NEW.status USING ERRCODE = '23514';
        END IF;
        NEW.updated_at = clock_timestamp();
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER validate_order_status BEFORE INSERT OR UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION validate_order_status();

CREATE FUNCTION record_order_status() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO order_status_history(order_id, from_status, to_status) VALUES (NEW.id, NULL, NEW.status);
    ELSIF NEW.status IS DISTINCT FROM OLD.status THEN
        INSERT INTO order_status_history(order_id, from_status, to_status) VALUES (NEW.id, OLD.status, NEW.status);
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER record_order_status AFTER INSERT OR UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION record_order_status();
