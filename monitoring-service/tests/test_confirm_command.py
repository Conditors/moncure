from decimal import Decimal

import pytest

from monitoring_service.services.competitor_import import ConfirmCompetitorCommand
from monitoring_service.services.product_import import ConfirmOwnProductCommand


@pytest.mark.parametrize(
    "price",
    ["0", "-1", "0.001", "10.009", "10000000000000", "NaN", "Infinity"],
)
def test_reject_invalid_confirmation_price(price: str) -> None:
    with pytest.raises(ValueError):
        ConfirmOwnProductCommand(name="Item", price=Decimal(price))
    with pytest.raises(ValueError):
        ConfirmCompetitorCommand(name="Item", current_price=Decimal(price))


@pytest.mark.parametrize(
    "changes",
    [
        {"name": " "},
        {"name": "я" * 129},
        {"article": "a" * 56, "source": "Store"},
        {"source": "s" * 51},
        {"article": "SKU"},
        {"article": "SKU", "source": " "},
        {"article": " ", "source": "Store"},
        {"name": "Item\x00name"},
        {"article": "SKU\x00", "source": "Store"},
        {"source": "Store\x00"},
    ],
)
def test_reject_invalid_confirmation_text(changes: dict[str, str]) -> None:
    with pytest.raises(ValueError):
        ConfirmOwnProductCommand(
            name=changes.get("name", "Item"),
            price=Decimal(1),
            article=changes.get("article"),
            source=changes.get("source"),
        )
    with pytest.raises(ValueError):
        ConfirmCompetitorCommand(
            name=changes.get("name", "Item"),
            current_price=Decimal(1),
            article=changes.get("article"),
            source=changes.get("source"),
        )


def test_accept_values_at_database_limits() -> None:
    command = ConfirmOwnProductCommand(
        name="я" * 128,
        price=Decimal("9999999999.99"),
        article="a" * 55,
        source="s" * 50,
    )
    assert command.price == Decimal("9999999999.99")
    competitor_command = ConfirmCompetitorCommand(
        name=command.name,
        current_price=command.price,
        article=command.article,
        source=command.source,
    )
    assert competitor_command.current_price == Decimal("9999999999.99")
