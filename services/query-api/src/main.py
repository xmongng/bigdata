from fastapi import FastAPI

from .api import articles, health
from .dependencies import connection_factory

app = FastAPI(title="Vietnamese News Lakehouse Query API")
app.include_router(health.router)
app.include_router(articles.router)

__all__ = ["app", "connection_factory"]
