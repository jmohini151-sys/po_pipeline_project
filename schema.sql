CREATE TABLE IF NOT EXISTS documents (          -- replaces S3
    id          TEXT PRIMARY KEY,               -- SHA-256 of the file
    content     BYTEA NOT NULL,
    created_at  TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE IF NOT EXISTS purchase_orders (    -- replaces ERP
    id           SERIAL PRIMARY KEY,
    document_id  TEXT REFERENCES documents(id),
    po_number    TEXT NOT NULL,
    po_date      DATE NOT NULL,
    vendor_name  TEXT NOT NULL,
    currency     CHAR(3) NOT NULL,
    tax          NUMERIC NOT NULL,
    total_amount NUMERIC NOT NULL,
    UNIQUE (vendor_name, po_number)
);
CREATE TABLE IF NOT EXISTS po_items (
    id          SERIAL PRIMARY KEY,
    po_id       INT REFERENCES purchase_orders(id),
    item_code   TEXT NOT NULL,
    description TEXT NOT NULL,
    quantity    NUMERIC NOT NULL,
    unit_price  NUMERIC NOT NULL
);
CREATE TABLE IF NOT EXISTS errors (
    id         SERIAL PRIMARY KEY,
    stage      TEXT, document TEXT, error TEXT,
    created_at TIMESTAMPTZ DEFAULT now()
);
