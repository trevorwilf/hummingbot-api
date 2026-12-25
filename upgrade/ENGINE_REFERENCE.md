# What the engine really sends and checks

Copied by the operator on 2026-12-24 from the owner's engine, commit `f92d01fe2` (batch HB-4 complete). You cannot open the engine from this repository; this file is the source to work from. The engine is installed in the
test environment: `import hummingbot...` and `import controllers.market_making.range_inventory_ladder` work in tests.

## The status reply once a stop has begun

`hummingbot/remote_iface/mqtt.py`:

```python
class StatusAfterStopResponse(StatusCommandMessage.Response):   # status: Optional[int], msg: Optional[str], data: Optional[Any]
    bot_run_id: Optional[str] = None
    stop_complete: bool = False
    cancel_failures: List[Dict[str, str]] = []
    in_flight_orders: List[Dict[str, str]] = []
    errors: List[str] = []
    bookings: Dict[str, Any] = {}
```

- The handler `MQTTCommands._on_cmd_status` answers with it, as `StatusAfterStopResponse(**trading_core.stop_record.to_dict())`, from the moment a stop begins until the next start. Before a stop the reply is the plain
  `StatusCommandMessage.Response`, which does not know these fields and drops them.
- When no strategy runs, the same reply has `status` 400 and `msg` "No strategy is currently running!". The strategy is gone before the stop is complete: the text alone proves nothing.
- `stop_complete` is written last. It stays false when a required step failed; another stop tries that step again.
- `cancel_failures`: one entry per order, `{"connector": ..., "order_id": <client order id>, "reason": "failed" | "not confirmed"}`. `in_flight_orders`: `{"connector": ..., "order_id": <client order id>}`. The key is
  `order_id` in both.
- `errors`: texts of the form "step: error". A complete stop can have errors. A failed booking is such an error too.
- `bookings`: by controller id, `{"result": "booked" | "nothing_to_book" | "failed", "reason": None or a text, "unresolved_orders": [...]}`, and `unavailable_fees` (a list of executor ids) when a fee was estimated. An entry
  of `unresolved_orders` has `connector`, `order_id`, `executor_id`, `filled_base`, `filled_quote` and `trade_ids`. Controllers without books report "nothing_to_book".

## The ladder's state file

The classes in `controllers/market_making/range_inventory_ladder.py` are **`RangeInventoryLadderController`** (a `ControllerBase`) and `RangeInventoryLadderConfig` (a `ControllerConfigBase`). There is no `RangeInventoryLadder`.
`_validate_loaded_state` and the version constants belong to the controller class. For a test, a subclass whose `__init__` sets only `config` and `market_data_provider` (with `time()`), and which has a property `state_path` of its own, is enough (in `RangeInventoryLadderController` it is a property that cannot be set); do not call the real
`__init__`. The purse journal is `controllers/_shared/purse_ledger.py`.

`STATE_SCHEMA_VERSION = 10`, `SUPPORTED_STATE_SCHEMA_VERSIONS = {6, 7, 8, 9, 10}`. `unresolved_orders` is optional and new in HB-4.3; `_load_state` calls `_validate_loaded_state` and sets the file aside when it raises.

```python
    def _validate_loaded_state(self, raw: Dict) -> Dict:
        if not isinstance(raw, dict):
            raise ValueError("State payload must be a JSON object")

        base_asset, quote_asset = split_hb_trading_pair(self.config.trading_pair)
        required_keys = {
            "schema_version",
            "controller_name",
            "controller_type",
            "controller_id",
            "connector_name",
            "trading_pair",
            "base_asset",
            "quote_asset",
            "initialized",
            "reserve_quote_balance",
            "reserve_base_balance",
            "initial_managed_quote",
            "initial_claimed_base_amount",
            "initial_reference_price",
            "initialized_timestamp",
        }
        missing_keys = sorted(required_keys - set(raw.keys()))
        if missing_keys:
            if "schema_version" in missing_keys:
                self.logger().warning(
                    f"State file {self.state_path} appears to be from a pre-v6 controller version "
                    "(missing schema_version). It will be quarantined and the controller will re-initialize "
                    "from current wallet balances."
                )
            raise ValueError(f"Missing required state keys: {', '.join(missing_keys)}")

        try:
            schema_version = int(raw.get("schema_version"))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Invalid schema_version: {raw.get('schema_version')}") from exc

        if schema_version not in self.SUPPORTED_STATE_SCHEMA_VERSIONS:
            raise ValueError(
                f"Unsupported state schema_version {schema_version}; supported versions: "
                f"{sorted(self.SUPPORTED_STATE_SCHEMA_VERSIONS)}"
            )

        if raw.get("controller_name") != self.config.controller_name:
            raise ValueError(
                f"State controller_name {raw.get('controller_name')} does not match {self.config.controller_name}"
            )
        if raw.get("controller_type") != self.config.controller_type:
            raise ValueError(
                f"State controller_type {raw.get('controller_type')} does not match {self.config.controller_type}"
            )
        if raw.get("controller_id") != self.config.id:
            raise ValueError(
                f"State controller_id {raw.get('controller_id')} does not match {self.config.id}"
            )
        if raw.get("connector_name") != self.config.connector_name:
            raise ValueError(
                f"State connector_name {raw.get('connector_name')} does not match {self.config.connector_name}"
            )
        if raw.get("trading_pair") != self.config.trading_pair:
            raise ValueError(
                f"State trading_pair {raw.get('trading_pair')} does not match {self.config.trading_pair}"
            )
        if raw.get("base_asset") != base_asset or raw.get("quote_asset") != quote_asset:
            raise ValueError(
                f"State assets {raw.get('base_asset')}-{raw.get('quote_asset')} do not match {base_asset}-{quote_asset}"
            )
        if raw.get("initialized") is not True:
            raise ValueError("State initialized flag must be true")

        validated = dict(raw)
        for key in [
            "reserve_quote_balance",
            "reserve_base_balance",
            "initial_managed_quote",
            "initial_claimed_base_amount",
            "initial_reference_price",
            "initialized_timestamp",
        ]:
            try:
                parsed = _safe_decimal(raw.get(key), f"state field '{key}'")
            except ValueError as exc:
                raise ValueError(str(exc)) from exc
            if parsed < Decimal("0"):
                raise ValueError(f"State field '{key}' must be non-negative")
            validated[key] = str(parsed)

        initialized_timestamp = Decimal(validated["initialized_timestamp"])
        now_ts = Decimal(str(self.market_data_provider.time()))
        if initialized_timestamp > (now_ts + self.STATE_MAX_FUTURE_SKEW_SECONDS):
            raise ValueError(
                f"State initialized_timestamp {initialized_timestamp} is unreasonably far in the future"
            )

        # Migration from v9 -> v10: derive owned_quote/owned_base from existing fields
        if "owned_quote" not in validated:
            initial_managed = Decimal(validated.get("initial_managed_quote", "0"))
            validated["owned_quote"] = str(initial_managed)
        if "owned_base" not in validated:
            initial_base = Decimal(validated.get("initial_claimed_base_amount", "0"))
            validated["owned_base"] = str(initial_base)
        # Self-balance hardening: derive the seed value (deploy-ceiling floor) for
        # states written before seed_value_quote existed. The realized seed value is
        # the initial managed quote plus the initial claimed base valued at the
        # initial reference price.
        if "seed_value_quote" not in validated:
            initial_managed = Decimal(validated.get("initial_managed_quote", "0"))
            initial_base = Decimal(validated.get("initial_claimed_base_amount", "0"))
            initial_ref = Decimal(validated.get("initial_reference_price", "0"))
            validated["seed_value_quote"] = str(initial_managed + initial_base * initial_ref)

        # v12 Issue 5: validate the ledger fields now that the v9->v10 migration defaults
        # guarantee the keys exist. A corrupt (negative / NaN / non-numeric) ledger value
        # must trip the quarantine path instead of loading silently and corrupting every
        # reported figure (managed fund value, PnL, deploy ceiling, reconciliation gap).
        for key in ["owned_quote", "owned_base", "seed_value_quote"]:
            try:
                parsed = _safe_decimal(validated.get(key), f"state field '{key}'")
            except ValueError as exc:
                raise ValueError(str(exc)) from exc
            if parsed < Decimal("0"):
                raise ValueError(f"State field '{key}' must be non-negative")
            validated[key] = str(parsed)

        # v12 Issue 5: tracked_fill_executor_ids must be a list; coerce anything else
        # (missing, null, scalar, dict) to an empty list so the fills-loop never crashes.
        if not isinstance(validated.get("tracked_fill_executor_ids"), list):
            validated["tracked_fill_executor_ids"] = []

        # hbpurse P2 (CLA-M03): validate booked_fill_progress with the SAME discipline as the
        # monetary fields. It is an OPTIONAL v10 key, so missing/None -> {}. But a value that
        # loads clean yet is unbookable (a non-dict payload, a non-string key, or a base/quote/
        # fees that is non-numeric / non-finite / negative) would raise EVERY booking cycle into
        # the blanket except -- booking silently dies while trading continues, and the poison
        # rides copy-forward to the next deploy. Refuse it here (quarantine) instead.
        progress_raw = validated.get("booked_fill_progress")
        if progress_raw is None:
            # Missing/None is a valid absence -> treated as {} by the booking read (the existing
            # `isinstance(progress_raw, dict)` guard). Leave the state UNTOUCHED (do NOT materialize
            # the key) so a pre-progress v10 file round-trips byte-identically -- the existing
            # test_v10_state_without_progress_loads_and_books_forward regression pins this.
            pass
        elif not isinstance(progress_raw, dict):
            raise ValueError("State field 'booked_fill_progress' must be a JSON object")
        else:
            for entry_key, entry_val in progress_raw.items():
                if not isinstance(entry_key, str):
                    raise ValueError(
                        f"State 'booked_fill_progress' key {entry_key!r} must be a string"
                    )
                if not isinstance(entry_val, dict):
                    raise ValueError(
                        f"State 'booked_fill_progress[{entry_key}]' entry must be a JSON object"
                    )
                for money_key in ("base", "quote", "fees"):
                    # default="0" mirrors the booking read (self._d(entry.get(k), "0")): a MISSING
                    # sub-key is fine (defaults to 0), a PRESENT non-numeric/non-finite one raises.
                    parsed = _safe_decimal(
                        entry_val.get(money_key),
                        f"booked_fill_progress[{entry_key}].{money_key}",
                        default="0",
                    )
                    if parsed < Decimal("0"):
                        raise ValueError(
                            f"State 'booked_fill_progress[{entry_key}].{money_key}' must be non-negative"
                        )
            # A valid progress map is left UNTOUCHED (loads byte-identically).

        # hbpurse P2 (CLA-M03): validate the P1 (F5/CLA-M02) optional keys too. MISSING keys are
        # fine -- a pre-P1 state file must still load, and each use-site applies its own default
        # (backward compat is pinned by test_pre_p1_state_without_reanchor_keys_loads; materializing
        # defaults here would break that byte-round-trip). A PRESENT but corrupt value trips the
        # quarantine (same discipline as the money fields).
        events_raw = validated.get("reanchor_events")
        if events_raw is not None:
            if not isinstance(events_raw, list):
                raise ValueError("State field 'reanchor_events' must be a list")
            # CDX-R03: a list is not enough -- each ELEMENT must be a well-formed event dict with
            # FINITE numeric fields. A malformed element (a bare string, a NaN amount) would ride
            # the load clean and later crash the reporting/journal read that iterates these events.
            for idx, event in enumerate(events_raw):
                if not isinstance(event, dict):
                    raise ValueError(f"State 'reanchor_events[{idx}]' must be a JSON object")
                for num_key in (
                    "ts", "old_owned_quote", "old_owned_base", "new_owned_quote",
                    "new_owned_base", "overclaim_quote", "wallet_quote_total", "wallet_base_total",
                ):
                    if num_key in event:
                        _safe_decimal(event.get(num_key), f"reanchor_events[{idx}].{num_key}")
        for offset_key in (
            "reanchor_offset_quote", "reanchor_offset_base",
            "reanchor_cut_quote_cum", "reanchor_cut_base_cum",
        ):
            if validated.get(offset_key) is None:
                continue
            parsed = _safe_decimal(validated.get(offset_key), f"state field '{offset_key}'", default="0")
            if parsed < Decimal("0"):
                raise ValueError(f"State field '{offset_key}' must be non-negative")
        # hbpurse P3 (F11): the optional init-time hold keys follow the SAME discipline -- MISSING is
        # fine (a pre-P3 state file loads), a PRESENT corrupt/negative value quarantines. Do NOT
        # materialize defaults (a clean file must round-trip byte-identically).
        for hold_key in ("init_unavailable_quote", "init_unavailable_base"):
            if validated.get(hold_key) is None:
                continue
            parsed = _safe_decimal(validated.get(hold_key), f"state field '{hold_key}'", default="0")
            if parsed < Decimal("0"):
                raise ValueError(f"State field '{hold_key}' must be non-negative")
        # CDX-R03: an offset timestamp is a CREATION time -- never negative, never in the future. A
        # far-future ts makes `now - ts` negative, so the expiry test `(now - ts) >= expiry` never
        # fires and the credit becomes IMMORTAL, absorbing genuine future debits and over-stating
        # owned_*. Bound it to the same skew window as initialized_timestamp (fail closed: a corrupt
        # clock is quarantined at load; _load_reanchor_offsets also drops a future ts at consumption
        # as defense in depth).
        offsets_now_ts = Decimal(str(self.market_data_provider.time()))
        for offset_ts_key in ("reanchor_offset_quote_ts", "reanchor_offset_base_ts"):
            if validated.get(offset_ts_key) is None:
                continue
            parsed_ts = _safe_decimal(validated.get(offset_ts_key), f"state field '{offset_ts_key}'")
            if parsed_ts < Decimal("0"):
                raise ValueError(f"State field '{offset_ts_key}' must be non-negative")
            if parsed_ts > (offsets_now_ts + self.STATE_MAX_FUTURE_SKEW_SECONDS):
                raise ValueError(
                    f"State field '{offset_ts_key}' {parsed_ts} is unreasonably far in the future"
                )

        # hbpurse P5 (F15): the OPTIONAL declared-flow state keys follow the SAME discipline as
        # the P1/P3 optional keys -- MISSING is a valid absence (a pre-P5 file loads untouched),
        # a PRESENT but corrupt value quarantines. The flow token strings must be strings; the
        # armed wallet baseline must be finite non-negative decimals; the arm ts is bounded to
        # the same future-skew window (a far-future arm ts would keep a stale baseline forever).
        for token_key in ("last_flow_token", "flow_arm_token"):
            token_val = validated.get(token_key)
            if token_val is not None and not isinstance(token_val, str):
                raise ValueError(f"State field '{token_key}' must be a string")
        for flow_amount_key in ("flow_arm_wallet_quote", "flow_arm_wallet_base"):
            if validated.get(flow_amount_key) is None:
                continue
            parsed = _safe_decimal(validated.get(flow_amount_key), f"state field '{flow_amount_key}'", default="0")
            if parsed < Decimal("0"):
                raise ValueError(f"State field '{flow_amount_key}' must be non-negative")
        if validated.get("flow_arm_ts") is not None:
            parsed_flow_ts = _safe_decimal(validated.get("flow_arm_ts"), "state field 'flow_arm_ts'")
            if parsed_flow_ts < Decimal("0"):
                raise ValueError("State field 'flow_arm_ts' must be non-negative")
            if parsed_flow_ts > (offsets_now_ts + self.STATE_MAX_FUTURE_SKEW_SECONDS):
                raise ValueError("State field 'flow_arm_ts' is unreasonably far in the future")
        # hbpurse P5 (CDX-R01): the pending flow intent -- MISSING/None is the healthy default; a
        # PRESENT value must be a dict carrying at least a non-empty string token (it is replayed
        # into the purse until durable, so a mangled intent must trip the quarantine, not silently
        # drain garbage). The other fields are re-validated by the purse append itself.
        pending_flow = validated.get("pending_flow_record")
        if pending_flow is not None:
            if not isinstance(pending_flow, dict):
                raise ValueError("State field 'pending_flow_record' must be an object or null")
            if not isinstance(pending_flow.get("token"), str) or not pending_flow.get("token"):
                raise ValueError("State field 'pending_flow_record' must carry a non-empty string token")
        # hbpurse P5 (CDX-R07): the carried-prune drift running total -- MISSING coerces to 0; a
        # PRESENT value must be a finite non-negative decimal (a corrupt one quarantines).
        if validated.get("carried_prune_drift_quote_cum") is not None:
            parsed_cum = _safe_decimal(validated.get("carried_prune_drift_quote_cum"),
                                       "state field 'carried_prune_drift_quote_cum'", default="0")
            if parsed_cum < Decimal("0"):
                raise ValueError("State field 'carried_prune_drift_quote_cum' must be non-negative")

        # hbpurse P4: the OPTIONAL v10 bridge marker `purse_initialized` (no schema bump).
        # MISSING is a valid absence (pre-purse file loads untouched); a PRESENT value must be a
        # strict bool -- anything else is corruption and trips the quarantine like the money
        # fields (the marker gates the fail-closed missing-purse abort, so a mangled value must
        # never load as accidentally-truthy or -falsy).
        if "purse_initialized" in validated and not isinstance(validated.get("purse_initialized"), bool):
            raise ValueError(
                f"State field 'purse_initialized' must be a boolean, got "
                f"{validated.get('purse_initialized')!r}"
            )

        validated["schema_version"] = self.STATE_SCHEMA_VERSION
        if schema_version != self.STATE_SCHEMA_VERSION:
            validated["migrated_from_schema_version"] = schema_version
        return validated

    def _load_reanchor_offsets(self, now: float) -> Tuple[Decimal, Decimal, bool]:
        """hbpurse P1 (F5): current re-anchor offset credits, honoring PER-ASSET expiry.

        Each credit ages from its OWN creation timestamp (CDX-R01): a later re-anchor on
        the other asset -- or a later cut merged into this asset's surviving credit -- must
        never rejuvenate an old credit's expiry clock.

        Returns (offset_quote, offset_base, cleared) where cleared=True means a non-zero
        stored credit was expired (older than reanchor_offset_expiry_seconds) or unreadable
        and now reads as zero -- the caller persists the cleared zeros on its next save.
        Zero is the fail-closed direction: an offset only ever REDUCES a debit, so dropping
        a doubtful credit means the debit applies in full and equity is never fabricated.
        """
        expiry = Decimal(self.config.reanchor_offset_expiry_seconds)
        now_d = None  # converted lazily: with no live credit the clock is never read
        loaded = []
        cleared = False
        for amount_key, ts_key in self.REANCHOR_OFFSET_KEYS:
            try:
                amount = max(Decimal("0"), _safe_decimal(
                    self._state.get(amount_key), amount_key, default="0"))
            except ValueError:
                loaded.append(Decimal("0"))
                cleared = True
                continue
            if amount <= Decimal("0"):
                loaded.append(Decimal("0"))
                continue
            try:
                offset_ts = _safe_decimal(self._state.get(ts_key), ts_key)
            except ValueError:
                # Unknown age -> treat as stale rather than immortal.
                loaded.append(Decimal("0"))
                cleared = True
                continue
            if now_d is None:
                now_d = Decimal(str(now))
            age = now_d - offset_ts
            # CDX-R03 defense-in-depth: a credit stamped in the FUTURE (age negative beyond the skew
            # window) can never be a real creation time -- treat it as stale rather than immortal (a
            # negative age would otherwise defeat the `age >= expiry` expiry test and let the credit
            # absorb genuine future debits). Load validation already quarantines such a ts; this is
            # the belt-and-suspenders at the consumption site.
            if age >= expiry or age < -self.STATE_MAX_FUTURE_SKEW_SECONDS:
                loaded.append(Decimal("0"))
                cleared = True
                continue
            loaded.append(amount)
        return loaded[0], loaded[1], cleared

    def _orders_left_open(self, progress: Any) -> List[Dict[str, Any]]:
        """The orders that the stop of the bot could not resolve, each with what `progress` (see
        booked_fill_progress) has of its executor. An order that an earlier stop has left open is still
        one of them as long as the connector follows it. `progress` has its executor only if the order
        has filled since."""
        progress = progress if isinstance(progress, dict) else {}
        orders = list(self.unresolved_orders)
        orders.extend(self._with_new_fills(entry) for entry in self._earlier_orders.values()
                      if self._is_still_tracked(entry["order_id"]))
        left_open = []
        for order in orders:
            booked = progress.get(order["executor_id"]) or {}
            left_open.append({**order, **{f"booked_{key}": str(booked.get(key, order.get(f"booked_{key}", "0")))
                                          for key in ("base", "quote", "fees")}})
        return left_open

    def _report_orders_left_open(self) -> None:
        """Name the orders that the last stop of the bot could not resolve, with what was booked of
        them. The state keeps them until the bot stops again. Nothing is booked or queried here."""
        orders = self._state.get("unresolved_orders")
        if not orders:
            return
        self.logger().warning(
            f"{self.config.id}: these orders could still be open when the bot was stopped last. What they "
            f"have filled after that is not in the ledger. It is booked when the bot stops, as far as the "
            f"connector still follows the orders: {orders!r}"
        )
        self._emit_structured("range_ladder_orders_left_open", orders=orders)
```
