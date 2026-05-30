CREATE TABLE IF NOT EXISTS products (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    category VARCHAR(100) NOT NULL,
    price DECIMAL(10, 2) NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS orders (
    id SERIAL PRIMARY KEY,
    customer_id INTEGER NOT NULL,
    status VARCHAR(50) NOT NULL,
    items JSONB NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);

-- Initial product catalogue (idempotent: re-running seeds is safe)
INSERT INTO products (name, category, price) VALUES
    ('Mechanical Keyboard',  'Accessories',  79.99),
    ('Wireless Mouse',       'Accessories',  39.99),
    ('27-inch Monitor',      'Electronics', 349.99),
    ('USB-C Hub',            'Accessories',  49.99),
    ('Laptop Stand',         'Accessories',  29.99),
    ('Noise-Cancelling Headphones', 'Electronics', 199.99),
    ('Webcam 4K',            'Electronics',  89.99),
    ('Ergonomic Chair',      'Furniture',   499.99),
    ('Standing Desk',        'Furniture',   699.99),
    ('LED Desk Lamp',        'Furniture',    35.99)
ON CONFLICT DO NOTHING;
