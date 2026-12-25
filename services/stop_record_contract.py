"""The record in which the engine says how a stop ended, and what it proves (API-3.2).

From the moment a stop begins until the next start, the engine answers a status request with these fields next to ``status`` and
``msg`` (``StatusAfterStopResponse`` in ``hummingbot/remote_iface/mqtt.py``; the format is in ``upgrade/ENGINE_REFERENCE.md``).
Before a stop, and from a bot of an older build, they are missing. ``tests/test_stop_record_contract.py`` compares the names and
the types with the engine that is installed.

That no strategy runs is no proof: the engine clears the strategy in the middle of its shutdown, before leftover orders are
cancelled and the records are written. ``stop_complete`` is written last.
"""
from typing import Any, Dict, List, Optional

STOP_COMPLETE = "stop_complete"
RUN_ID = "bot_run_id"
CANCEL_FAILURES = "cancel_failures"
IN_FLIGHT_ORDERS = "in_flight_orders"
ERRORS = "errors"
BOOKINGS = "bookings"

STOP_RECORD_FIELDS = (STOP_COMPLETE, RUN_ID, CANCEL_FAILURES, IN_FLIGHT_ORDERS, ERRORS, BOOKINGS)

# The fields of one entry of ``bookings``, and what its result can be.
RESULT = "result"
UNRESOLVED_ORDERS = "unresolved_orders"
BOOKING_FAILED = "failed"
BOOKING_DONE = ("booked", "nothing_to_book")


def stop_record(reply: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The record in a status reply. None when there is none: no stop has begun, or the bot is of an older build."""
    if reply is None or reply.get(STOP_COMPLETE) is None:
        return None
    return {name: reply.get(name) for name in STOP_RECORD_FIELDS}


def is_of_the_stop(record: Dict[str, Any], before: Optional[Dict[str, Any]], strategy_ran: bool) -> bool:
    """True when the record is known to belong to the run that is stopped now, and not to another one.

    ``before`` is the status reply from before the stop was requested, None when the bot did not answer.
    ``strategy_ran`` says whether a strategy ran then. Without a record in that reply no stop had begun, so the record came
    with this one. With a record, the run had stopped or was stopping already, and the run id has to be the same.

    The engine drops its record at the next start, so a complete stop next to a running strategy should not occur. If it does,
    it is the one of an earlier run.
    """
    run_id = record[RUN_ID]
    if before is None or not run_id:
        return False
    earlier = stop_record(before)
    if earlier is None:
        return True
    if strategy_ran and earlier[STOP_COMPLETE] is True:
        return run_id != earlier[RUN_ID]
    return run_id == earlier[RUN_ID]


def number_of(record: Dict[str, Any], name: str) -> Optional[int]:
    """How many entries the engine lists under ``name``. None when that cannot be read, never zero instead."""
    entries = record.get(name)
    return len(entries) if isinstance(entries, list) else None


def stop_problems(record: Dict[str, Any]) -> List[str]:
    """Why a stop was not clean. A field that cannot be read counts as a problem, never as zero.

    A booking that failed names its controller. So does one with orders that the stop could not resolve: what they fill after
    it is not in the books. Only numbers and names are given, because the texts of the engine can contain an address."""
    problems = []
    for name in (CANCEL_FAILURES, IN_FLIGHT_ORDERS, ERRORS):
        number = number_of(record, name)
        if number is None:
            problems.append(f"{name}: not known")
        elif number:
            problems.append(f"{name}: {number}")
    bookings = record[BOOKINGS]
    if not isinstance(bookings, dict):
        return problems + [f"{BOOKINGS}: not known"]
    for controller_id, booking in sorted(bookings.items()):
        last_booking = f"the last booking of controller '{controller_id}'"
        if not isinstance(booking, dict):
            problems.append(f"{last_booking}: not known")
            continue
        if booking.get(RESULT) == BOOKING_FAILED:
            problems.append(f"{last_booking} failed")
        elif booking.get(RESULT) not in BOOKING_DONE:
            problems.append(f"{last_booking}: result not known")
        unresolved = number_of(booking, UNRESOLVED_ORDERS)
        if unresolved != 0:
            problems.append(f"{last_booking}: {UNRESOLVED_ORDERS}: {'not known' if unresolved is None else unresolved}")
    return problems
