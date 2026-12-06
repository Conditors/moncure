from decimal import Decimal

from pydantic import TypeAdapter

from monitoring_service.contracts.collection import Price

_price_adapter = TypeAdapter[Decimal](Price)


def validate_import_confirmation(
    *, name: str, price: Decimal, article: str | None, source: str | None
) -> None:
    _price_adapter.validate_python(price, strict=True)
    for label, value, limit in (
        ("Name", name, 128),
        ("Article", article, 55),
        ("Source", source, 50),
    ):
        if value is not None and (
            not value.strip() or "\x00" in value or len(value) > limit
        ):
            raise ValueError(
                f"{label} must be non-blank, contain no NUL characters, "
                f"and be at most {limit} characters."
            )
    if article is not None and source is None:
        raise ValueError("Source is required when article is provided.")
