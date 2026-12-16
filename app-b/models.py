from typing import Literal
from pydantic import BaseModel, Field


class LoginRequest(BaseModel):
    username: str = Field(min_length=1, max_length=64)
    password: str = Field(min_length=1, max_length=128)


class StatusUpdateRequest(BaseModel):
    status: Literal["dikemas", "siap_diambil", "selesai", "rejected"]
    reason: str = Field(default="", max_length=240)


class RestockRequest(BaseModel):
    add_stock: int = Field(gt=0, le=500)


class RecoverMessageRequest(BaseModel):
    action: Literal["requeue", "dismiss"] = "requeue"
    quantity_override: int | None = Field(default=None, gt=0, le=20)
