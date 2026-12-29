from datetime import datetime
from typing import Dict, List

from fastapi import APIRouter, Depends, HTTPException

from deps import get_accounts_service
from models.portfolio import PortfolioHistoryPage
from models.trading import PortfolioDistributionFilterRequest, PortfolioHistoryFilterRequest, PortfolioStateFilterRequest
from services.accounts_service import AccountsService

router = APIRouter(tags=["Portfolio"], prefix="/portfolio")


def _selected_state(states, filters, changed=()):
    return {
        account: {
            name: rows for name, rows in connectors.items()
            if (not filters.connector_names or name in filters.connector_names) and (account, name) not in changed
        }
        for account, connectors in states.items()
        if not filters.account_names or account in filters.account_names
    }


def _with_gaps(response, gaps):
    # '@' cannot occur in an account name. The state route keeps its existing
    # account -> connector -> list of records shape, even for this optional field.
    if gaps:
        response["@incomplete"] = gaps
    return response


@router.post("/state", response_model=Dict[str, Dict[str, List[Dict]]])
async def get_portfolio_state(
    filter_request: PortfolioStateFilterRequest,
    accounts_service: AccountsService = Depends(get_accounts_service)
):
    """
    Get the current state of all or filtered accounts portfolio.

    Args:
        filter_request: JSON payload with filtering criteria including:
            - account_names: Optional list of account names to filter by
            - connector_names: Optional list of connector names to filter by
            - skip_gateway: If True, skip Gateway wallet balance updates for faster CEX-only queries
            - refresh: If True, refresh balances from exchanges. If False, return cached state.

    Returns:
        Account states with connector balances. Optional @incomplete lists missing_balances
        by account and connector, and unpriced_tokens by account, connector and token.
    """
    changed = ()
    if filter_request.refresh:
        changed = await accounts_service.update_account_state(
            skip_gateway=filter_request.skip_gateway,
            account_names=filter_request.account_names,
            connector_names=filter_request.connector_names
        )

    state = _selected_state(accounts_service.get_accounts_state(), filter_request, changed)
    configured = accounts_service.portfolio_credentials(filter_request.account_names, filter_request.connector_names)
    return _with_gaps(state, accounts_service.portfolio_gaps(state, configured))


@router.post("/history", response_model=PortfolioHistoryPage, response_model_exclude_unset=True)
async def get_portfolio_history(
    filter_request: PortfolioHistoryFilterRequest,
    accounts_service: AccountsService = Depends(get_accounts_service)
):
    """
    Get the historical state of all or filtered accounts portfolio with pagination and interval sampling.

    The interval parameter allows you to control data granularity:
    - 5m: Raw data (default, collected every 5 minutes)
    - 15m: One data point every 15 minutes
    - 30m: One data point every 30 minutes
    - 1h: One data point every hour
    - 4h: One data point every 4 hours
    - 12h: One data point every 12 hours
    - 1d: One data point every day

    Using larger intervals significantly reduces response size and improves performance.

    Optional @incomplete describes the latest pass. Individual history items can
    report only unpriced tokens from the stored rows. An absent row can mean a
    successful empty read or a connector that was not configured at the time.

    Args:
        filter_request: JSON payload with filtering criteria (account_names, connector_names,
                       start_time, end_time, limit, cursor, interval)

    Returns:
        Paginated response with historical portfolio data sampled at the requested interval
    """
    try:
        # Convert integer timestamps to datetime objects
        start_time_dt = datetime.fromtimestamp(filter_request.start_time / 1000) if filter_request.start_time else None
        end_time_dt = datetime.fromtimestamp(filter_request.end_time / 1000) if filter_request.end_time else None

        # Single query handles both all-accounts and filtered-accounts cases (IN filter),
        # returning data ordered by timestamp desc with a consistent pagination cursor.
        data, next_cursor, has_more = await accounts_service.load_account_state_history(
            limit=filter_request.limit,
            cursor=filter_request.cursor,
            start_time=start_time_dt,
            end_time=end_time_dt,
            interval=filter_request.interval,
            account_names=filter_request.account_names
        )

        configured = accounts_service.portfolio_credentials(filter_request.account_names, filter_request.connector_names)
        latest = _selected_state(accounts_service.get_accounts_state(), filter_request)
        gaps = accounts_service.portfolio_gaps(latest, configured)
        history = []
        for item in data:
            state = _selected_state(item.get("state", {}), filter_request)
            snapshot_gaps = accounts_service.portfolio_gaps(state)
            history.append(_with_gaps({**item, "state": state}, snapshot_gaps))

        return PortfolioHistoryPage(
            data=history,
            **_with_gaps({}, gaps),
            pagination={
                "limit": filter_request.limit,
                "has_more": has_more,
                "next_cursor": next_cursor,
                "current_cursor": filter_request.cursor,
                "filters": {
                    "account_names": filter_request.account_names,
                    "connector_names": filter_request.connector_names,
                    "start_time": filter_request.start_time,
                    "end_time": filter_request.end_time,
                    "interval": filter_request.interval
                }
            }
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/distribution")
async def get_portfolio_distribution(
    filter_request: PortfolioDistributionFilterRequest,
    accounts_service: AccountsService = Depends(get_accounts_service)
):
    """
    Get portfolio distribution by tokens with percentages across all or filtered accounts.

    Args:
        filter_request: JSON payload with filtering criteria

    Returns:
        Token distribution with percentages, values and breakdown by accounts/connectors.
        Optional @incomplete lists missing balances and unpriced tokens in the selected accounts.
    """
    # Aggregate the selected rows once. Filtering the already rounded distribution
    # counted duplicate names twice and used a different response shape for lists.
    state = _selected_state(accounts_service.get_accounts_state(), filter_request)
    accounts = list(dict.fromkeys(filter_request.account_names or []))
    single = accounts[0] if len(accounts) == 1 else None
    distribution = accounts_service.get_portfolio_distribution(single, state=state)
    if len(accounts) > 1:
        distribution["account_filter"] = "filtered"

    if filter_request.connector_names:
        entries = [row for row in distribution["distribution"] if row["total_value"] > 0]
        distribution.update(distribution=entries, token_count=len(entries))
    elif len(filter_request.account_names or []) > 1:
        # Retain the multi-account fields even when every supplied name is the same.
        distribution["total_value"] = distribution["total_portfolio_value"]
        distribution["tokens"] = {
            row["token"]: {"token": row["token"], "value": row["total_value"],
                           "percentage": row["percentage"], "accounts": row["accounts"]}
            for row in distribution["distribution"]
        }
        distribution["accounts"] = {
            account: {} for account, connectors in state.items() if any(connectors.values())
        }

    configured = accounts_service.portfolio_credentials(filter_request.account_names, filter_request.connector_names)
    return _with_gaps(distribution, accounts_service.portfolio_gaps(state, configured))


@router.get("/accounts-distribution")
async def get_accounts_distribution(
    accounts_service: AccountsService = Depends(get_accounts_service)
):
    """
    Get portfolio distribution by accounts with percentages.

    Returns:
        Account percentages, values and breakdown by connector. Optional
        @incomplete lists missing balances and unpriced tokens on the latest pass.
    """
    state = accounts_service.get_accounts_state()
    distribution = accounts_service.get_account_distribution(state=state)
    return _with_gaps(distribution, accounts_service.portfolio_gaps(state, accounts_service.portfolio_credentials()))
