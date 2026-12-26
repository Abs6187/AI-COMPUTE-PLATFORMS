from typing import Optional

from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, EmailStr, Field, field_validator

METRO_CITIES = {
    "Bengaluru",
    "Mumbai",
    "Delhi",
    "Chennai",
    "Kolkata",
    "Hyderabad",
    "Pune",
}


class Customer(BaseModel):
    id: int
    name: str
    email: EmailStr
    age: Optional[int] = Field(default=None, ge=0, le=120)
    phone: Optional[str] = None
    city: str = "Bengaluru"

    @field_validator("city")
    @classmethod
    def validate_metro_city(cls, value: str) -> str:
        normalized = value.strip().title()
        if normalized not in METRO_CITIES:
            raise ValueError(
                f"'{value}' is not a supported metro city. Allowed: {sorted(METRO_CITIES)}"
            )
        return normalized


app = FastAPI(title="Customers CRUD API")

customers_db: dict[int, Customer] = {
    1: Customer(
        id=1,
        name="Vinod Kumar",
        email="vinod@example.com",
        age=42,
        phone="9876543210",
        city="Bengaluru",
    ),
    2: Customer(
        id=2,
        name="Aarav Sharma",
        email="aarav@example.com",
        age=28,
        phone="9123456780",
        city="Mumbai",
    ),
}


@app.get("/")
def root():
    return {"message": "Customers API is running", "docs": "/docs"}


@app.get("/customers", response_model=list[Customer])
def get_all_customers():
    return list(customers_db.values())


@app.get("/customers/{customer_id}", response_model=Customer)
def get_customer(customer_id: int):
    customer = customers_db.get(customer_id)
    if not customer:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Customer with id={customer_id} not found",
        )
    return customer


@app.post("/customers", response_model=Customer, status_code=status.HTTP_201_CREATED)
def create_customer(customer: Customer):
    if customer.id in customers_db:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Customer with id={customer.id} already exists",
        )
    customers_db[customer.id] = customer
    return customer


@app.put("/customers/{customer_id}", response_model=Customer)
def update_customer(customer_id: int, updated: Customer):
    if customer_id not in customers_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Customer with id={customer_id} not found",
        )
    if updated.id != customer_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Path customer_id and payload id must match",
        )
    customers_db[customer_id] = updated
    return updated


@app.delete("/customers/{customer_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_customer(customer_id: int):
    if customer_id not in customers_db:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Customer with id={customer_id} not found",
        )
    del customers_db[customer_id]
