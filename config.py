import os
from celery import Celery
from dotenv import load_dotenv

load_dotenv()
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

app = Celery("po", broker=REDIS_URL, include=["workers"])
app.conf.task_acks_late = True              # keep the job if a worker crashes
app.conf.worker_prefetch_multiplier = 1
app.conf.task_routes = {                    # one queue per worker
    "w1": {"queue": "email"},    "w2": {"queue": "check"},
    "w3": {"queue": "store"},    "w4": {"queue": "extract"},
    "w5": {"queue": "validate"}, "w6": {"queue": "database"},
    "w7": {"queue": "errors"}, "w8": {"queue": "notify"},
    "w9": {"queue": "notify"},
}
app.conf.beat_schedule = {"check-mail": {"task": "w1", "schedule": 10.0}}
