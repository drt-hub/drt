"""MySQL 8.4 replace-swap safety and AUTO_INCREMENT smoke tests."""

from __future__ import annotations

from typing import Any

import pytest

from drt.config.models import MySQLDestinationConfig, SyncOptions
from drt.destinations.mysql import MySQLDestination

from .conftest import require_docker

pytestmark = pytest.mark.local_sql_smoke

pymysql = pytest.importorskip("pymysql")
testcontainers_mysql = pytest.importorskip("testcontainers.mysql")


def _admin(container: Any) -> Any:
    return _connect(container, user="root", password=container.root_password)


def _connect(container: Any, *, user: str | None = None, password: str | None = None) -> Any:
    return pymysql.connect(
        host=container.get_container_host_ip(),
        port=int(container.get_exposed_port(3306)),
        user=user or container.username,
        password=password or container.password,
        database=container.dbname,
        autocommit=False,
    )


def _config(container: Any, table: str, *, user: str | None = None) -> MySQLDestinationConfig:
    return MySQLDestinationConfig(
        type="mysql",
        host=container.get_container_host_ip(),
        port=int(container.get_exposed_port(3306)),
        dbname=container.dbname,
        user=user or container.username,
        password="leastpass" if user else container.password,
        table=table,
        upsert_key=["id"],
        introspect_schema=False,
    )


def test_mysql_swap_preserves_auto_increment_position() -> None:
    require_docker()
    with testcontainers_mysql.MySqlContainer("mysql:8.4") as mysql:
        conn = _connect(mysql)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "CREATE TABLE swap_ids ("
                    "id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, value VARCHAR(32) NOT NULL)"
                )
                cur.execute("INSERT INTO swap_ids (value) VALUES ('old')")
                cur.execute("ALTER TABLE swap_ids AUTO_INCREMENT = 100")
            conn.commit()
        finally:
            conn.close()

        destination = MySQLDestination()
        options = SyncOptions(mode="replace", replace_strategy="swap")
        assert (
            destination.load(
                [{"id": 1, "value": "new-one"}, {"id": 2, "value": "new-two"}],
                _config(mysql, "swap_ids"),
                options,
            ).success
            == 2
        )
        destination.finalize_sync(_config(mysql, "swap_ids"), options)

        verify = _connect(mysql)
        try:
            with verify.cursor() as cur:
                cur.execute("INSERT INTO swap_ids (value) VALUES ('generated')")
                cur.execute("SELECT id FROM swap_ids WHERE value = 'generated'")
                assert cur.fetchone() == (100,)
                cur.execute(
                    "SELECT COUNT(*) FROM information_schema.tables "
                    "WHERE table_schema = DATABASE() AND table_name = 'swap_ids__drt_old'"
                )
                assert cur.fetchone() == (0,)
        finally:
            verify.close()


def test_mysql_swap_refuses_incoming_fk_and_truncate_is_not_suggested() -> None:
    require_docker()
    with testcontainers_mysql.MySqlContainer("mysql:8.4") as mysql:
        conn = _connect(mysql)
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE TABLE swap_parent (id INT PRIMARY KEY, value VARCHAR(32))")
                cur.execute(
                    "CREATE TABLE swap_child (id INT PRIMARY KEY, parent_id INT, "
                    "CONSTRAINT fk_swap_child_parent FOREIGN KEY (parent_id) "
                    "REFERENCES swap_parent(id))"
                )
                cur.execute("INSERT INTO swap_parent VALUES (1, 'old')")
                cur.execute("INSERT INTO swap_child VALUES (1, 1)")
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(ValueError, match="incoming foreign key") as raised:
            MySQLDestination().load(
                [{"id": 1, "value": "new"}],
                _config(mysql, "swap_parent"),
                SyncOptions(mode="replace", replace_strategy="swap"),
            )

        assert "replace_strategy: truncate" not in str(raised.value)
        verify = _connect(mysql)
        try:
            with verify.cursor() as cur:
                cur.execute(
                    "SELECT COUNT(*) FROM information_schema.tables "
                    "WHERE table_schema = DATABASE() AND table_name = 'swap_parent__drt_swap'"
                )
                assert cur.fetchone() == (0,)
                cur.execute("SELECT value FROM swap_parent")
                assert cur.fetchone() == ("old",)
        finally:
            verify.close()


def test_mysql_swap_refuses_outgoing_fk_and_truncate_still_works() -> None:
    require_docker()
    with testcontainers_mysql.MySqlContainer("mysql:8.4") as mysql:
        conn = _connect(mysql)
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE TABLE swap_fk_parent (id INT PRIMARY KEY)")
                cur.execute("INSERT INTO swap_fk_parent VALUES (1), (2)")
                cur.execute(
                    "CREATE TABLE swap_fk_child (id INT PRIMARY KEY, parent_id INT, "
                    "CONSTRAINT fk_swap_fk_parent FOREIGN KEY (parent_id) "
                    "REFERENCES swap_fk_parent(id))"
                )
                cur.execute("INSERT INTO swap_fk_child VALUES (1, 1)")
            conn.commit()
        finally:
            conn.close()

        config = _config(mysql, "swap_fk_child")
        with pytest.raises(ValueError, match="outgoing foreign key") as raised:
            MySQLDestination().load(
                [{"id": 2, "parent_id": 2}],
                config,
                SyncOptions(mode="replace", replace_strategy="swap"),
            )
        assert "replace_strategy: truncate" in str(raised.value)

        result = MySQLDestination().load(
            [{"id": 2, "parent_id": 2}],
            config,
            SyncOptions(mode="replace", replace_strategy="truncate"),
        )
        assert result.success == 1


def test_mysql_swap_refuses_triggers() -> None:
    require_docker()
    with testcontainers_mysql.MySqlContainer("mysql:8.4") as mysql:
        conn = _admin(mysql)
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE TABLE swap_trigger (id INT PRIMARY KEY, value VARCHAR(32))")
                cur.execute(
                    "CREATE TRIGGER swap_trigger_after_insert AFTER INSERT ON swap_trigger "
                    "FOR EACH ROW SET @drt_swap_trigger_seen = NEW.id"
                )
            conn.commit()
        finally:
            conn.close()

        with pytest.raises(ValueError, match="trigger"):
            MySQLDestination().load(
                [{"id": 1, "value": "new"}],
                _config(mysql, "swap_trigger"),
                SyncOptions(mode="replace", replace_strategy="swap"),
            )


def test_mysql_swap_clean_table_works_with_least_privilege_grants() -> None:
    """The metadata guard must not add a grant beyond today's swap DDL grants."""
    require_docker()
    with testcontainers_mysql.MySqlContainer("mysql:8.4") as mysql:
        admin = _admin(mysql)
        try:
            with admin.cursor() as cur:
                cur.execute("CREATE TABLE least_priv_swap (id INT PRIMARY KEY, value VARCHAR(32))")
                cur.execute("CREATE USER 'drt_swap_user'@'%' IDENTIFIED BY 'leastpass'")
                cur.execute(
                    f"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP "
                    f"ON `{mysql.dbname}`.* TO 'drt_swap_user'@'%'"
                )
            admin.commit()
        finally:
            admin.close()

        config = _config(mysql, "least_priv_swap", user="drt_swap_user")
        options = SyncOptions(mode="replace", replace_strategy="swap")
        destination = MySQLDestination()
        assert destination.load([{"id": 1, "value": "new"}], config, options).success == 1
        destination.finalize_sync(config, options)


def test_mysql_swap_with_a_child_table_the_user_cannot_see_is_rolled_back() -> None:
    """The preflight cannot see the key, so the cutover itself must recover."""
    require_docker()
    with testcontainers_mysql.MySqlContainer("mysql:8.4") as mysql:
        admin = _admin(mysql)
        try:
            with admin.cursor() as cur:
                cur.execute(f"CREATE TABLE {mysql.dbname}.seen (id INT PRIMARY KEY, v VARCHAR(8))")
                cur.execute(f"INSERT INTO {mysql.dbname}.seen VALUES (1, 'old')")
                cur.execute("CREATE DATABASE hidden")
                cur.execute(
                    "CREATE TABLE hidden.child (id INT, CONSTRAINT fk_hidden FOREIGN KEY (id) "
                    f"REFERENCES {mysql.dbname}.seen(id))"
                )
                cur.execute("CREATE USER 'drt_swap_user'@'%' IDENTIFIED BY 'leastpass'")
                cur.execute(
                    "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP "
                    f"ON `{mysql.dbname}`.* TO 'drt_swap_user'@'%'"
                )
            admin.commit()

            config = _config(mysql, "seen", user="drt_swap_user")
            options = SyncOptions(mode="replace", replace_strategy="swap")
            destination = MySQLDestination()
            with pytest.raises(Exception, match="(?i)foreign key"):
                destination.load([{"id": 2, "v": "new"}], config, options)
                destination.finalize_sync(config, options)

            admin.commit()
            with admin.cursor() as cur:
                cur.execute(f"SELECT id, v FROM {mysql.dbname}.seen")
                assert cur.fetchall() == ((1, "old"),)
                cur.execute(
                    "SELECT referenced_table_name FROM information_schema.key_column_usage "
                    "WHERE constraint_name = 'fk_hidden'"
                )
                assert cur.fetchall() == (("seen",),)
                cur.execute(
                    "SELECT table_name FROM information_schema.tables "
                    f"WHERE table_schema = '{mysql.dbname}'"
                )
                assert cur.fetchall() == (("seen",),)
        finally:
            admin.close()


def test_mysql_swap_refuses_a_second_run_on_the_same_table() -> None:
    require_docker()
    with testcontainers_mysql.MySqlContainer("mysql:8.4") as mysql:
        conn = _connect(mysql)
        try:
            with conn.cursor() as cur:
                cur.execute("CREATE TABLE swap_twice (id INT PRIMARY KEY, value VARCHAR(32))")
            conn.commit()
        finally:
            conn.close()

        config = _config(mysql, "swap_twice")
        options = SyncOptions(mode="replace", replace_strategy="swap")
        first, second = MySQLDestination(), MySQLDestination()
        first.load([{"id": 1, "value": "first"}], config, options)
        with pytest.raises(ValueError, match="already running"):
            second.load([{"id": 2, "value": "second"}], config, options)
        first.finalize_sync(config, options)

        # The lock is released after cutover.
        second.load([{"id": 3, "value": "third"}], config, options)
        second.finalize_sync(config, options)
        verify = _connect(mysql)
        try:
            with verify.cursor() as cur:
                cur.execute("SELECT id, value FROM swap_twice")
                assert cur.fetchall() == ((3, "third"),)
        finally:
            verify.close()


def test_mysql_swap_on_servers_without_stats_expiry() -> None:
    """MariaDB, like MySQL 5.7, has no information_schema_stats_expiry."""
    require_docker()
    with testcontainers_mysql.MySqlContainer("mariadb:11") as mysql:
        conn = _connect(mysql)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "CREATE TABLE swap_old (id INT AUTO_INCREMENT PRIMARY KEY, value VARCHAR(8))"
                )
            conn.commit()
        finally:
            conn.close()

        config = _config(mysql, "swap_old")
        options = SyncOptions(mode="replace", replace_strategy="swap")
        destination = MySQLDestination()
        destination.load([{"id": 1, "value": "new"}], config, options)
        destination.finalize_sync(config, options)
        verify = _connect(mysql)
        try:
            with verify.cursor() as cur:
                cur.execute("SELECT id, value FROM swap_old")
                assert cur.fetchall() == ((1, "new"),)
        finally:
            verify.close()


@pytest.mark.parametrize("change", ["column", "index", "lock", "lock_between_batches", "abandoned"])
def test_mysql_swap_guards_against_changes_during_the_run(change: str) -> None:
    require_docker()
    with testcontainers_mysql.MySqlContainer("mysql:8.4") as mysql:
        admin = _admin(mysql)
        try:
            with admin.cursor() as cur:
                cur.execute(f"CREATE TABLE {mysql.dbname}.guarded (id INT PRIMARY KEY)")
            admin.commit()
            config = _config(mysql, "guarded")
            options = SyncOptions(mode="replace", replace_strategy="swap")
            first = MySQLDestination()
            first.load([{"id": 1}], config, options)
            if change == "abandoned":
                # The engine calls this on every exit, including a failed source.
                first.reset_write_state(config, options)
                second = MySQLDestination()
                second.load([{"id": 2}], config, options)
                second.finalize_sync(config, options)
                expected = ((2,),)
            else:
                with admin.cursor() as cur:
                    if change == "column":
                        cur.execute(f"ALTER TABLE {mysql.dbname}.guarded ADD COLUMN extra INT")
                        match = "columns or indexes changed"
                    elif change == "index":
                        cur.execute(f"CREATE UNIQUE INDEX added ON {mysql.dbname}.guarded (id)")
                        match = "columns or indexes changed"
                    else:
                        assert first._swap_lock_conn is not None
                        cur.execute(f"KILL {first._swap_lock_conn.thread_id()}")
                        match = "lock was lost"
                admin.commit()
                with pytest.raises(RuntimeError, match=match):
                    if change == "lock_between_batches":
                        first.load([{"id": 3}], config, options)
                    else:
                        first.finalize_sync(config, options)
                expected = ()
            admin.commit()
            with admin.cursor() as cur:
                cur.execute(f"SELECT id FROM {mysql.dbname}.guarded")
                assert cur.fetchall() == expected
        finally:
            admin.close()
