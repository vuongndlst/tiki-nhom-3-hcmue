DROP TABLE IF EXISTS products;

CREATE TABLE products (
    id                BIGINT PRIMARY KEY,
    sku               TEXT,
    name              TEXT,
    price             NUMERIC,
    list_price        NUMERIC,
    discount          NUMERIC,
    discount_rate     NUMERIC,
    rating_average    REAL,
    review_count      INTEGER,
    order_count       INTEGER,
    favourite_count   INTEGER,
    thumbnail_url     TEXT,
    quantity_sold     TEXT,
    original_price    NUMERIC,
    seller_id         BIGINT,
    seller            TEXT,
    seller_product_id BIGINT,
    brand_name        TEXT,
    category_l1_name  TEXT,
    category_l2_name  TEXT,
    category_l3_name  TEXT
);

-- Indexes để tối ưu truy vấn phân tích
CREATE INDEX idx_products_category_l3_name ON products(category_l3_name);
CREATE INDEX idx_products_rating_average   ON products(rating_average);
CREATE INDEX idx_products_brand            ON products(brand_name);
