"""Fresh disposable schema and registered metadata must match exactly."""

from sqlalchemy import inspect, text

import app.models  # noqa: F401
import app.native_intelligence.models  # noqa: F401
from app.db.base import Base
from app.native_intelligence.disposable_guard import verify_test_connection


def test_fresh_schema_exactly_matches_model_tables(pg_engine):
    with pg_engine.connect() as connection:
        verify_test_connection(connection)
        schema = connection.scalar(text("select current_schema()"))
        assert schema.startswith("finguard_04t_head_")
        assert connection.scalar(text("select version_num from alembic_version")) == "010b04er11"
        tables = set(inspect(connection).get_table_names(schema=schema))
    assert tables == set(Base.metadata.tables) | {"alembic_version"}
