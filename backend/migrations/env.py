"""Alembic migration environment."""

from logging.config import fileConfig
from pathlib import Path

from alembic import context
from sqlalchemy import engine_from_config, pool, text
from sqlalchemy.engine import make_url

import app.models  # noqa: F401 - registers all mapped tables
import app.native_intelligence.models  # noqa: F401 - registers shadow tables
from app.core.config import get_settings
from app.db.base import Base

config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

database_url = get_settings().database_url
if not database_url:
    raise RuntimeError("DATABASE_URL is required to run Alembic")
config.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
target_metadata = Base.metadata


def run_migrations_offline() -> None:
    context.configure(
        url=database_url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
        hide_parameters=True,
    )
    with connectable.connect() as connection:
        parsed = make_url(database_url)
        if parsed.username == "fg_test_owner" and parsed.database == "finguard_migration_test":
            identity = connection.execute(
                text(
                    "select current_database(), current_user, host(inet_server_addr()), "
                    "inet_server_port(), current_setting('data_directory'), "
                    "current_setting('listen_addresses'), "
                    "(select system_identifier::text from pg_control_system()), "
                    "(select rolsuper from pg_roles where rolname=current_user)"
                )
            ).one()
            expected_dir = (
                Path(__file__).resolve().parents[2]
                / "artifacts/fraud-improvement/experiment-010B"
                / "replay-provenance-prototype-04u02b/disposable-pg-data"
            )
            if (
                tuple(identity[:4])
                != ("finguard_migration_test", "fg_test_owner", "127.0.0.1", 55461)
                or Path(identity[4]).resolve() != expected_dir.resolve()
                or tuple(identity[5:]) != ("127.0.0.1", "7722593084181218144", False)
            ):
                raise RuntimeError("unexpected isolated migration database identity")
            connection.commit()
        if parsed.username == "fg_test_owner" and parsed.database == "finguard_test":
            from app.native_intelligence.disposable_guard import (
                validate_test_url,
                verify_test_connection,
            )

            validate_test_url(
                parsed.set(query={}).render_as_string(hide_password=False), require_schema=False
            )
            options = parsed.query.get("options")
            if set(parsed.query) != {"options"} or not isinstance(options, str):
                raise RuntimeError("disposable migration schema required")
            prefix = "-csearch_path="
            if not options.startswith(prefix) or not options[len(prefix) :].startswith("finguard_"):
                raise RuntimeError("disposable migration schema required")
            schema = options[len(prefix) :]
            verify_test_connection(connection)
            if connection.scalar(text("select current_schema()")) != schema:
                raise RuntimeError("disposable migration schema mismatch")
            owner = connection.scalar(
                text("select pg_get_userbyid(nspowner) from pg_namespace where nspname=:name"),
                {"name": schema},
            )
            if (
                owner != "fg_test_owner"
                or connection.scalar(
                    text("select rolsuper from pg_roles where rolname=current_user")
                )
                is not False
            ):
                raise RuntimeError("disposable migration owner mismatch")
            # This newly opened connection owns the read-only identity transaction.
            connection.commit()
        context.configure(connection=connection, target_metadata=target_metadata, compare_type=True)
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
