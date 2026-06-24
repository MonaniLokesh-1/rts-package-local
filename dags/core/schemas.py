from typing import Any, Dict, Optional
from pydantic import BaseModel, Field


class OrderAdditionalData(BaseModel):
    additional_name: Optional[str] = None


class OrderResponseSchema(BaseModel):
    order_id:             str            = Field(..., description="Order ID")
    universal_rts_number: str            = Field(..., description="Universal RTS number")
    first_borrower:       Optional[str]  = Field(None, description="Primary borrower name")
    second_borrower:      Optional[str]  = Field(None, description="Secondary borrower name")
    street:               Optional[str]  = Field(None, description="Street address")
    city:                 Optional[str]  = Field(None, description="City name")
    county:               Optional[str]  = Field(None, description="County name")
    state:                Optional[str]  = Field(None, description="State code")
    zip_code:             Optional[str]  = Field(None, description="ZIP or postal code")
    country:              Optional[str]  = Field(None, description="Country name")
    order_notes:          Optional[str]  = Field(None, description="Raw order notes")


# Type alias used as the parameter type for tasks that receive the full order context dict.
OrderDetails = Dict[str, Any]
