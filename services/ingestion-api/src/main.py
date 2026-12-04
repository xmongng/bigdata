from fastapi import FastAPI

from .api import drive, health, ingestion
from .dependencies import get_outbox

app = FastAPI(title="Vietnamese News Lakehouse Ingestion API")
app.include_router(health.router)
app.include_router(drive.router)
app.include_router(ingestion.router)

__all__ = ["app", "get_outbox"]
