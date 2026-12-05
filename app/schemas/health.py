"""Shapes of GET /health and GET /ready."""

from pydantic import BaseModel


class HealthResponse(BaseModel):
    status: str
    database: str


class ReadyResponse(BaseModel):
    status: str
    postgres: str
