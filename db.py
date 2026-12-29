import os
import psycopg

def connect():
    # "with connect() as conn" commits on success and rolls back on error
    return psycopg.connect(os.environ["DATABASE_URL"])

def save_document(doc_id, content):
    with connect() as conn:
        conn.execute("INSERT INTO documents (id, content) VALUES (%s, %s) "
                     "ON CONFLICT DO NOTHING", (doc_id, content))

def read_document(doc_id):
    with connect() as conn:
        return bytes(conn.execute("SELECT content FROM documents WHERE id = %s",
                                  (doc_id,)).fetchone()[0])

def save_po(doc_id, po):
    with connect() as conn:                 # header + items: all or nothing
        row = conn.execute(
            """INSERT INTO purchase_orders (document_id, po_number, po_date,
                   vendor_name, currency, tax, total_amount)
               VALUES (%(doc)s, %(po_number)s, %(po_date)s, %(vendor_name)s,
                   %(currency)s, %(tax)s, %(total_amount)s)
               ON CONFLICT (vendor_name, po_number) DO NOTHING RETURNING id""",
            {**po, "doc": doc_id}).fetchone()
        if row is None:
            old = conn.execute("SELECT document_id FROM purchase_orders WHERE "
                               "vendor_name = %s AND po_number = %s",
                               (po["vendor_name"], po["po_number"])).fetchone()
            if old[0] == doc_id:
                return False                     # same file again: already saved
            raise ValueError(f"PO {po['po_number']} already exists with a different file")
        for item in po["items"]:
            conn.execute(
                """INSERT INTO po_items (po_id, item_code, description, quantity, unit_price)
                   VALUES (%(po_id)s, %(item_code)s, %(description)s,
                           %(quantity)s, %(unit_price)s)""",
                {**item, "po_id": row[0]})
        return True

def save_error(stage, document, error):
    with connect() as conn:
        conn.execute("INSERT INTO errors (stage, document, error) VALUES (%s, %s, %s)",
                     (stage, document, error))
