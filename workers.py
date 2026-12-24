import base64, email, hashlib, imaplib, json, os, smtplib
from email.message import EmailMessage
from pathlib import Path

import pdfplumber
from celery import Task
from pydantic import ValidationError

from config import app
from db import read_document, save_document, save_error, save_po
from models import PurchaseOrder
import json
import os


from google import genai
from google.genai import errors, types

MODELS = [
    os.getenv("GEMINI_MODEL", "gemini-3.8-flash"),
    os.getenv("GEMINI_FALLBACK_MODEL", "gemini-3.5-flash"),
]

GEMINI_RETRY = dict(
    autoretry_for=(errors.ServerError,),  # 5xx, including 503
    retry_backoff=10,        # 30s, 60s, 120s ...
    retry_backoff_max=100,   # at most 10 minutes per wait
    retry_jitter=True,       # randomises waits so tasks don't retry together
    max_retries=6,
)

INBOX = Path("data")
INBOX.mkdir(exist_ok=True)

class SafeTask(Task):
    """If a task fails for good, tell worker 7."""
    def on_failure(self, exc, task_id, args, kwargs, einfo):
        app.send_task("w7", args=[self.name, str(args[0] if args else ""), str(exc)])

RETRY = dict(base=SafeTask, autoretry_for=(Exception,), retry_backoff=True, max_retries=3)

# ---------- Worker 1: fetch emails ----------
@app.task(name="w1")
def fetch_emails():
    mail = imaplib.IMAP4_SSL(os.environ["IMAP_HOST"])
    mail.login(os.environ["IMAP_USER"], os.environ["IMAP_PASSWORD"])
    mail.select("INBOX")
    _, data = mail.search(None, "UNSEEN")
    for num in data[0].split():
        _, msg_data = mail.fetch(num, "(BODY.PEEK[])")
        msg = email.message_from_bytes(msg_data[0][1])
        for part in msg.walk():
            name = part.get_filename()
            if not name or not name.lower().endswith(".pdf"):
                continue
            content = part.get_payload(decode=True)
            path = INBOX / f"{hashlib.sha256(content).hexdigest()}.pdf"
            path.write_bytes(content)
            check_document.delay(str(path))
        mail.store(num, "+FLAGS", "\\Seen")   # mark read only after queuing
    mail.logout()

# ---------- Worker 2: is this really a PO? ----------
@app.task(name="w2", dont_autoretry_for=(ValueError,), **RETRY)
def check_document(path):
    with pdfplumber.open(path) as pdf:
        text = " ".join(page.extract_text() or "" for page in pdf.pages)
    clean = " ".join(text.split()).lower()
    # Scanned PDFs have no text: let them through, Claude can read them
    if clean and "purchase order" not in clean and "p.o." not in clean:
        raise ValueError("Document does not look like a purchase order")
    store_document.delay(path)

# ---------- Worker 3: save the PDF in the database ----------
@app.task(name="w3", **RETRY)
def store_document(path):
    doc_id = Path(path).stem                  # same file = same id
    save_document(doc_id, Path(path).read_bytes())
    extract_data.delay(doc_id)

# ---------- Worker 4: extract data with AI ----------
PROMPT = """Extract this purchase order. Reply with JSON only, matching this schema:
{schema}
Use YYYY-MM-DD dates and 3-letter currency codes. Use null for anything missing; never guess."""

@app.task(name="w4", **GEMINI_RETRY)
def extract_data(doc_id):
    schema = PurchaseOrder.model_json_schema()
    contents = [
        types.Part.from_bytes(data=read_document(doc_id), mime_type="application/pdf"),
        PROMPT.format(schema=json.dumps(schema)),
    ]
    config = types.GenerateContentConfig(
        response_mime_type="application/json",
        response_json_schema=schema,
    )

    with genai.Client() as client:
        for i, model in enumerate(MODELS):
            try:
                response = client.models.generate_content(
                    model=model, contents=contents, config=config
                )
                break
            except errors.ServerError:
                if i == len(MODELS) - 1:
                    raise  # both failed, so Celery retries later

    validate_data.delay(doc_id, json.loads(response.text))

# ---------- Worker 5: validate with Pydantic ----------
@app.task(name="w5", base=SafeTask)           # no retry: bad data stays bad
def validate_data(doc_id, data):
    try:
        po = PurchaseOrder.model_validate(data)
    except ValidationError as e:
        raise ValueError(f"Validation failed: {e}")
    save_to_database.delay(doc_id, po.model_dump(mode="json"))

# ---------- Worker 6: save the PO in the database ----------
@app.task(name="w6", **RETRY)
def save_to_database(doc_id, po):
    save_po(doc_id, po)

# ---------- Worker 7: handle errors ----------
@app.task(name="w7")
def handle_error(stage, item, error):
    report = {"stage": stage, "document": item, "error": error}
    save_error(stage, item, error)
    msg = EmailMessage()
    msg["Subject"] = f"PO pipeline failed at {stage}"
    msg["From"], msg["To"] = os.environ["IMAP_USER"], os.environ["ALERT_EMAIL"]
    msg.set_content(json.dumps(report, indent=2))
    with smtplib.SMTP_SSL(os.environ["SMTP_HOST"], 465) as smtp:
        smtp.login(os.environ["IMAP_USER"], os.environ["IMAP_PASSWORD"])
        smtp.send_message(msg)
