-- SQLite example for a disposable application database.
CREATE TABLE example_orders (
    id INTEGER PRIMARY KEY,
    region TEXT NOT NULL,
    amount_cents INTEGER NOT NULL,
    updated_at DATETIME NOT NULL
);

INSERT INTO example_orders (id, region, amount_cents, updated_at) VALUES
    (1, 'North', 1490, '2026-11-30 09:10:00'),
    (2, 'South', 2500, '2026-12-01 10:00:00'),
    (3, 'North', 3200, '2026-12-01 10:00:00');
