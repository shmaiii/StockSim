"""Regression checks for self-trade prevention in the order book."""

from __future__ import annotations

import unittest
import uuid
from datetime import datetime, timezone

from utils.orders import Order, OrderBook, OrderStatus, OrderType, Side


def order(*, agent_id: str, side: Side, price: float | None, quantity: int = 10) -> Order:
    return Order(
        order_id=uuid.uuid4(),
        instrument="AAPL",
        side=side,
        original_quantity=quantity,
        order_type=OrderType.MARKET if price is None else OrderType.LIMIT,
        agent_id=agent_id,
        price=price,
        timestamp=datetime.now(timezone.utc),
    )


class OrderBookSelfTradePreventionTests(unittest.TestCase):
    def test_crossing_quotes_from_one_agent_cancel_the_aggressor(self) -> None:
        book = OrderBook("AAPL")
        resting_bid = order(agent_id="maker", side=Side.BUY, price=100.0)
        crossing_ask = order(agent_id="maker", side=Side.SELL, price=99.0)

        book.add_order(resting_bid)
        book.add_order(crossing_ask)

        self.assertEqual(len(book.trade_history), 0)
        self.assertEqual(crossing_ask.status, OrderStatus.CANCELED)
        self.assertEqual(resting_bid.status, OrderStatus.ACTIVE)

    def test_market_order_skips_its_own_resting_quote(self) -> None:
        book = OrderBook("AAPL")
        own_ask = order(agent_id="maker", side=Side.SELL, price=100.0)
        external_ask = order(agent_id="retail", side=Side.SELL, price=101.0)
        market_buy = order(agent_id="maker", side=Side.BUY, price=None)

        book.add_order(own_ask)
        book.add_order(external_ask)
        book.add_order(market_buy)

        self.assertEqual(own_ask.status, OrderStatus.CANCELED)
        self.assertEqual(len(book.trade_history), 1)
        self.assertEqual(book.trade_history[0]["sell_agent"], "retail")


if __name__ == "__main__":
    unittest.main()
