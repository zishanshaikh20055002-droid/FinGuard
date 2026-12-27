"""Customer wallet account endpoints."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.accounts.service import (
    account_data,
    create_customer_account,
    get_account,
    get_account_balance,
)
from app.api.v1.schemas import AccountCreate
from app.auth.dependencies import CurrentUser
from app.auth.permissions import require_account_view, require_permission_for
from app.db.session import get_db_session
from app.models import Account

router = APIRouter(prefix="/accounts", tags=["accounts"])
DbSession = Annotated[Session, Depends(get_db_session)]


@router.get("")
def wallets(
    session: DbSession,
    user: CurrentUser,
    offset: int = Query(0, ge=0, le=2_147_483_647),
    limit: int = Query(12, ge=1, le=25),
) -> dict:
    require_permission_for(user, "wallet:own:read")
    ids = session.scalars(
        select(Account.id)
        .where(Account.owner_user_id == user.id, Account.account_type == "liability")
        .order_by(Account.created_at, Account.id)
        .offset(offset)
        .limit(limit)
    )
    return {"items": [get_account_balance(session, key) for key in ids]}


@router.post("", status_code=status.HTTP_201_CREATED)
def create_account(request: AccountCreate, session: DbSession, user: CurrentUser) -> dict:
    require_permission_for(user, "wallet:create")
    return create_customer_account(session, request.currency, user.id)


@router.get("/{account_id}")
def read_account(account_id: UUID, session: DbSession, user: CurrentUser) -> dict:
    account = get_account(session, account_id)
    require_account_view(user, account)
    return account_data(account)


@router.get("/{account_id}/balance")
def read_balance(account_id: UUID, session: DbSession, user: CurrentUser) -> dict:
    require_account_view(user, get_account(session, account_id))
    return get_account_balance(session, account_id)
