CREATE TABLE products (
    product_id VARCHAR(32) PRIMARY KEY,
    product_name TEXT NOT NULL,
    price NUMERIC(10, 2) NOT NULL CHECK (price >= 0)
);

CREATE TABLE inventory (
    product_id VARCHAR(32) NOT NULL REFERENCES products (product_id),
    store_id VARCHAR(32) NOT NULL,
    stock_quantity INTEGER NOT NULL CHECK (stock_quantity >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (product_id, store_id)
);

INSERT INTO products (product_id, product_name, price) VALUES
    ('P001', 'Reusable Water Bottle', 12.50),
    ('P002', 'Cotton Tote Bag', 8.00),
    ('P003', 'Desk Organizer', 19.99),
    ('P004', 'LED Reading Lamp', 27.50),
    ('P005', 'Travel Mug', 15.75);

INSERT INTO inventory (product_id, store_id, stock_quantity) VALUES
    ('P001', 'STORE_01', 120),
    ('P001', 'STORE_02', 80),
    ('P002', 'STORE_01', 75),
    ('P002', 'STORE_02', 90),
    ('P003', 'STORE_01', 40),
    ('P003', 'STORE_02', 55),
    ('P004', 'STORE_01', 30),
    ('P004', 'STORE_02', 25),
    ('P005', 'STORE_01', 60),
    ('P005', 'STORE_02', 45);
