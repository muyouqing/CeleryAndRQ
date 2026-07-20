"""Celery application configuration."""
from celery import Celery

app = Celery(
    "financial_analysis",
    broker="redis://localhost:6379/0",
    backend="redis://localhost:6379/1",
)

app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    task_track_started=True,
    # acks_late + prefetch=1 => an in-flight task is redelivered to another
    # worker if this worker crashes/is killed before acking, at the cost of
    # possible re-execution on failure. This is the key reliability knob
    # we demo against RQ's default (non-redelivering) behavior.
    task_acks_late=True,
    worker_prefetch_multiplier=1,
)

app.autodiscover_tasks(["celery_app"])
