from datetime import date
from decimal import Decimal
from pydantic import BaseModel, Field, model_validator

class LineItem(BaseModel):
    item_code: str = Field(min_length=1)
    description: str
    quantity: Decimal = Field(gt=0)
    unit_price: Decimal = Field(ge=0)

class PurchaseOrder(BaseModel):
    po_number: str = Field(min_length=1)
    po_date: date
    vendor_name: str = Field(min_length=1)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    items: list[LineItem] = Field(min_length=1)
    tax: Decimal = Field(default=Decimal("0"), ge=0)
    total_amount: Decimal = Field(gt=0)

    @model_validator(mode="after")
    def check_total(self):
        expected = sum(i.quantity * i.unit_price for i in self.items) + self.tax
        if abs(expected - self.total_amount) > Decimal("1"):
            raise ValueError(f"Total mismatch: expected {expected}, got {self.total_amount}")
        return self
