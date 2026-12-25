"""Which values of ``orders.status`` mean that the order can still trade.

The only definition. The active orders query, the order summary and the mapping between the
database and the connector all use it. An order that waits for its cancellation is active:
until the exchange confirms the cancellation the order is on the book and can be filled.
The retirement of a bot does not go by this table: it asks the exchange.
"""

ORDER_SUBMITTED = "SUBMITTED"
ORDER_OPEN = "OPEN"
ORDER_PARTIALLY_FILLED = "PARTIALLY_FILLED"
ORDER_PENDING_CANCEL = "PENDING_CANCEL"

ACTIVE_ORDER_STATUSES = (
    ORDER_SUBMITTED,
    ORDER_OPEN,
    ORDER_PARTIALLY_FILLED,
    ORDER_PENDING_CANCEL,
)
