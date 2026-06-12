"""Celery application instance for the glacis project."""

import os

from celery import Celery

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "glacis.settings")

app = Celery("glacis")
app.config_from_object("django.conf:settings", namespace="CELERY")
app.autodiscover_tasks()
