import uuid

import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):

    initial = True
    dependencies = []

    operations = [
        migrations.CreateModel(
            name="Vendor",
            fields=[
                (
                    "id",
                    models.BigAutoField(
                        auto_created=True,
                        primary_key=True,
                        serialize=False,
                        verbose_name="ID",
                    ),
                ),
                ("slug", models.SlugField(max_length=64, unique=True)),
                ("name", models.CharField(max_length=255)),
                ("description", models.TextField(blank=True, default="")),
                ("created_at", models.DateTimeField(auto_now_add=True)),
            ],
        ),
        migrations.CreateModel(
            name="RawWebhookEvent",
            fields=[
                (
                    "id",
                    models.UUIDField(
                        default=uuid.uuid4,
                        editable=False,
                        primary_key=True,
                        serialize=False,
                    ),
                ),
                ("received_at", models.DateTimeField(auto_now_add=True, db_index=True)),
                ("vendor", models.CharField(db_index=True, max_length=64)),
                ("idempotency_key", models.CharField(max_length=64)),
                ("raw_payload", models.JSONField()),
                (
                    "status",
                    models.CharField(
                        choices=[
                            ("RECEIVED", "Received"),
                            ("PROCESSING", "Processing"),
                            ("PROCESSED", "Processed"),
                            ("DEAD_LETTER", "Dead Letter"),
                        ],
                        db_index=True,
                        default="RECEIVED",
                        max_length=16,
                    ),
                ),
                ("attempts", models.PositiveSmallIntegerField(default=0)),
                ("error", models.TextField(blank=True, default="")),
            ],
            options={
                "constraints": [
                    models.UniqueConstraint(
                        fields=("vendor", "idempotency_key"),
                        name="uniq_transport_dedup",
                    )
                ],
            },
        ),
        migrations.CreateModel(
            name="Entity",
            fields=[
                (
                    "id",
                    models.UUIDField(
                        default=uuid.uuid4,
                        editable=False,
                        primary_key=True,
                        serialize=False,
                    ),
                ),
                (
                    "entity_type",
                    models.CharField(
                        choices=[("SHIPMENT", "Shipment"), ("INVOICE", "Invoice")],
                        db_index=True,
                        max_length=16,
                    ),
                ),
                (
                    "current_state",
                    models.CharField(blank=True, max_length=32, null=True),
                ),
                ("current_state_at", models.DateTimeField(blank=True, null=True)),
                ("first_seen", models.DateTimeField(auto_now_add=True)),
                ("last_updated", models.DateTimeField(auto_now=True)),
                ("attributes", models.JSONField(default=dict)),
            ],
        ),
        migrations.CreateModel(
            name="EntityIdentifier",
            fields=[
                (
                    "id",
                    models.BigAutoField(
                        auto_created=True,
                        primary_key=True,
                        serialize=False,
                        verbose_name="ID",
                    ),
                ),
                (
                    "entity",
                    models.ForeignKey(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="identifiers",
                        to="webhooks.entity",
                    ),
                ),
                (
                    "kind",
                    models.CharField(
                        choices=[
                            ("BILL_OF_LADING", "Bill of Lading"),
                            ("CONTAINER", "Container"),
                            ("INVOICE_DOC_REF", "Invoice Doc Ref"),
                            ("OTHER", "Other"),
                        ],
                        max_length=32,
                    ),
                ),
                ("value", models.CharField(db_index=True, max_length=128)),
            ],
            options={
                "constraints": [
                    models.UniqueConstraint(
                        fields=("kind", "value"), name="uniq_identifier"
                    )
                ],
            },
        ),
        migrations.CreateModel(
            name="NormalizedEvent",
            fields=[
                (
                    "id",
                    models.UUIDField(
                        default=uuid.uuid4,
                        editable=False,
                        primary_key=True,
                        serialize=False,
                    ),
                ),
                (
                    "raw_event",
                    models.OneToOneField(
                        on_delete=django.db.models.deletion.CASCADE,
                        related_name="normalized",
                        to="webhooks.rawwebhookevent",
                    ),
                ),
                (
                    "entity",
                    models.ForeignKey(
                        blank=True,
                        null=True,
                        on_delete=django.db.models.deletion.SET_NULL,
                        related_name="events",
                        to="webhooks.entity",
                    ),
                ),
                ("event_type", models.CharField(db_index=True, max_length=16)),
                (
                    "canonical_state",
                    models.CharField(blank=True, max_length=32, null=True),
                ),
                ("event_at", models.DateTimeField(db_index=True)),
                ("confidence", models.FloatField()),
                ("is_anomalous", models.BooleanField(default=False)),
                ("extracted", models.JSONField()),
                ("llm_model", models.CharField(max_length=64)),
            ],
            options={
                "ordering": ["event_at"],
                "constraints": [
                    models.UniqueConstraint(
                        fields=("entity", "canonical_state", "event_at"),
                        name="uniq_semantic_dedup",
                    )
                ],
            },
        ),
    ]
