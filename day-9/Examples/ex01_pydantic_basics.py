from typing import Optional

from pydantic import BaseModel, EmailStr, Field, ValidationError, field_validator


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

    def __str__(self) -> str:
        return (
            f"Customer(id={self.id!r}, name={self.name!r}, "
            f"email={self.email!r}, age={self.age!r}, phone={self.phone!r}, city={self.city!r})"
        )


def main():
    # 1. Valid full customer (city normalized from "  mumbai " -> "Mumbai")
    c1 = Customer(
        id=12,
        name="Vinod Kumar",
        email="vinod@example.com",
        age=42,
        phone="9876543210",
        city="  mumbai ",
    )
    print("c1:", c1)
    print(f"{type(c1)=}")
    print("json:", c1.model_dump_json())

    # 2. Automatic type coercion + Optional fields as None (null)
    c2 = Customer(
        id="25",
        name="Aarav Sharma",
        email="aarav@example.com",
        age=None,
        phone=None,
        city="delhi",
    )
    print("\nc2 (nullable age/phone = None):", c2)

    # 3. Invalid EmailStr and non-metro city
    try:
        Customer(id=30, name="Bad Input", email="not-an-email", age=25, city="Jaipur")
    except ValidationError as err:
        print("\nInvalid EmailStr & non-metro city error:")
        print(err)

    # 4. Null (None) passed to required non-nullable fields (id, name, email)
    try:
        Customer(id=None, name=None, email=None, age=-5)
    except ValidationError as err:
        print("\nNull values on required fields + negative age error:")
        print(err)

# print()


if __name__ == "__main__":
    main()
