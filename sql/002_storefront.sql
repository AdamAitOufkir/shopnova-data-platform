SET search_path TO shopnova, public;
ALTER TABLE products
    ADD COLUMN category text NOT NULL DEFAULT 'Everyday carry',
    ADD COLUMN brand text NOT NULL DEFAULT 'ShopNova',
    ADD COLUMN description text NOT NULL DEFAULT '',
    ADD COLUMN image_url text NOT NULL DEFAULT '/static/images/placeholder.svg',
    ADD COLUMN featured boolean NOT NULL DEFAULT false;
CREATE INDEX products_category_idx ON products(category);
CREATE TABLE order_delivery (
    order_id bigint PRIMARY KEY REFERENCES orders(id),
    recipient text NOT NULL,
    address text NOT NULL,
    city text NOT NULL,
    postal_code text NOT NULL,
    country text NOT NULL,
    payment_method text NOT NULL DEFAULT 'pay_on_delivery' CHECK (payment_method='pay_on_delivery')
);
