from django.urls import path

from . import views

urlpatterns = [
    path("vendors/", views.vendor_list, name="vendor_list"),
    path("vendors/<slug:slug>/", views.vendor_detail, name="vendor_detail"),
    path("webhooks/<str:vendor>/", views.ingest_webhook, name="ingest_webhook"),
    path("entities/<str:entity_id>/", views.get_entity, name="get_entity"),
    path("events/<str:event_id>/", views.get_event, name="get_event"),
]
