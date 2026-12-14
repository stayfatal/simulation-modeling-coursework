-- Синтетическая БД продаж по мотивам примера из справочника (Busy Database):
-- регионы → клиенты → заказы → строки заказов → товары.
-- Генерация детерминирована (setseed), объём: 200 000 заказов, ~1,1 млн строк.

DROP TABLE IF EXISTS order_line, sales_order, product, customer, territory;

SELECT setseed(0.42);

CREATE TABLE territory (
    id   int PRIMARY KEY,
    name text NOT NULL
);
INSERT INTO territory
SELECT g, 'Регион ' || g FROM generate_series(1, 10) g;

CREATE TABLE customer (
    id           int PRIMARY KEY,
    name         text NOT NULL,
    territory_id int NOT NULL REFERENCES territory
);
INSERT INTO customer
SELECT g, 'Клиент ' || g, 1 + g % 10 FROM generate_series(1, 20000) g;

CREATE TABLE product (
    id         int PRIMARY KEY,
    name       text NOT NULL,
    category   text NOT NULL,
    list_price numeric(10, 2) NOT NULL
);
INSERT INTO product
SELECT g,
       'Товар ' || g,
       (ARRAY['Велосипеды', 'Компоненты', 'Одежда', 'Аксессуары'])[1 + g % 4],
       round((5 + random() * 2000)::numeric, 2)
FROM generate_series(1, 1000) g;

CREATE TABLE sales_order (
    id           int PRIMARY KEY,
    customer_id  int NOT NULL REFERENCES customer,
    territory_id int NOT NULL REFERENCES territory,
    order_date   date NOT NULL,
    status       smallint NOT NULL,
    total_due    numeric(12, 2)
);
INSERT INTO sales_order (id, customer_id, territory_id, order_date, status)
SELECT g, c, 1 + c % 10, date '2023-01-01' + (random() * 1000)::int, 1 + (random() * 3)::int
FROM (SELECT g, 1 + (random() * 19999)::int AS c FROM generate_series(1, 200000) g) s;

CREATE TABLE order_line (
    order_id   int NOT NULL REFERENCES sales_order,
    line_no    int NOT NULL,
    product_id int NOT NULL REFERENCES product,
    qty        int NOT NULL,
    unit_price numeric(10, 2) NOT NULL,
    discount   numeric(4, 2) NOT NULL,
    PRIMARY KEY (order_id, line_no)
);
-- o.id * 0 делает генератор коррелированным, чтобы число строк менялось от заказа к заказу
INSERT INTO order_line
SELECT x.order_id, x.line_no, p.id, x.qty, p.list_price, x.discount
FROM (SELECT o.id AS order_id,
             l    AS line_no,
             1 + (random() * 999)::int AS pid,
             1 + (random() * 9)::int   AS qty,
             (ARRAY[0, 0, 0, 0.05, 0.10, 0.15])[1 + (random() * 5)::int] AS discount
      FROM sales_order o
      CROSS JOIN LATERAL generate_series(1, 1 + (random() * 9 + o.id * 0)::int) l) x
JOIN product p ON p.id = x.pid;

UPDATE sales_order o
SET total_due = s.total
FROM (SELECT order_id, sum(qty * unit_price * (1 - discount)) AS total
      FROM order_line GROUP BY order_id) s
WHERE s.order_id = o.id;

CREATE INDEX ON sales_order (territory_id, order_date);
CREATE INDEX ON sales_order (customer_id);
ANALYZE;
