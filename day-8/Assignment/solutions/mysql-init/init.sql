CREATE DATABASE IF NOT EXISTS retail_db;
USE retail_db;

CREATE TABLE IF NOT EXISTS customers (
    customer_id INT PRIMARY KEY,
    customer_name VARCHAR(100) NOT NULL,
    tier VARCHAR(20) NOT NULL,
    discount_pct DOUBLE NOT NULL
);

INSERT INTO customers (customer_id, customer_name, tier, discount_pct) VALUES
(1, 'Aarav Sharma', 'PLATINUM', 15.0),
(2, 'Priya Nair', 'GOLD', 10.0),
(3, 'Rohan Verma', 'STANDARD', 0.0),
(4, 'Sneha Kulkarni', 'PLATINUM', 15.0),
(5, 'Vikram Joshi', 'GOLD', 10.0),
(6, 'Ananya Iyer', 'STANDARD', 5.0)
ON DUPLICATE KEY UPDATE
    customer_name = VALUES(customer_name),
    tier = VALUES(tier),
    discount_pct = VALUES(discount_pct);

CREATE TABLE IF NOT EXISTS enriched_orders (
    order_id INT,
    customer_id INT,
    product_id INT,
    city VARCHAR(50),
    category VARCHAR(50),
    quantity INT,
    gross_amount DOUBLE,
    net_amount DOUBLE,
    tier VARCHAR(20),
    event_ts TIMESTAMP
);

CREATE TABLE IF NOT EXISTS city_window_revenue (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    city VARCHAR(50),
    category VARCHAR(50),
    order_count BIGINT,
    total_net_revenue DOUBLE
);
