# Copyright 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1

# Tests for row versioning, a Scylla-only feature: a table created
# WITH versioning = {...} keeps every written state of a row as a separate
# clustering row, keyed by its last clustering column (the version column).
# The tests here cover the DDL (which tables may use the option, how it is
# stored and described, and which ALTER TABLE changes are allowed), the
# writes: each write sets a whole logical row - the primary key without the
# version column, or with the version of the latest row - and writes both its
# latest row, whose version is 9223372036854775807, and a history row whose
# version is the write timestamp, and the reads: a SELECT that does not
# restrict the version column reads only the latest rows, and one that does
# reads the rows it names, history included.

import json

import pytest
from cassandra.protocol import ConfigurationException, InvalidRequest
from cassandra.query import UNSET_VALUE, SimpleStatement

from .util import ScyllaMetrics, new_test_table, new_type, unique_key_int, unique_name


@pytest.fixture(scope="function", autouse=True)
def all_tests_are_scylla_only(scylla_only):
    pass


SCHEMA = "pk int, ck int, ver bigint, a int, b text, deleted boolean, PRIMARY KEY (pk, ck, ver)"
VERSIONING = "versioning = {'deleted_column': 'deleted', 'history_ttl': '604800'}"
VERSIONING_MAP = {'deleted_column': 'deleted', 'history_ttl': '604800'}
EXTRA = f" WITH CLUSTERING ORDER BY (ck ASC, ver DESC) AND {VERSIONING}"
# The version of the latest row of every logical row.
LATEST = 9223372036854775807


# A versioned table shared by the write tests, each of which uses its own
# partition.
@pytest.fixture(scope="module")
def table(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA) as table:
        yield table


def latest(cql, table, pk, ck=1):
    return list(cql.execute(f"SELECT a, b, deleted FROM {table} WHERE pk = {pk} AND ck = {ck}"))


def history(cql, table, pk, ck=1):
    return list(cql.execute(f"SELECT ver, a, b, deleted FROM {table} WHERE pk = {pk} AND ck = {ck} AND ver < {LATEST}"))


# Every row of a partition, latest and history rows alike.
def all_rows(cql, table, pk):
    return list(cql.execute(f"SELECT * FROM {table} WHERE pk = {pk} AND ver <= {LATEST} ALLOW FILTERING"))


def versioning_of(cql, table):
    ks, name = table.split('.')
    versioning = cql.execute(f"SELECT versioning FROM system_schema.scylla_tables "
                             f"WHERE keyspace_name = '{ks}' AND table_name = '{name}'").one().versioning
    return None if versioning is None else dict(versioning)


def describe(cql, table):
    return cql.execute(f"DESC TABLE {table}").one().create_statement


def columns_of(cql, table):
    ks, name = table.split('.')
    return {row.column_name for row in cql.execute(f"SELECT column_name FROM system_schema.columns "
                                                   f"WHERE keyspace_name = '{ks}' AND table_name = '{name}'")}


def create_rejected(cql, keyspace, schema, extra, exception, match=None):
    with pytest.raises(exception, match=match):
        with new_test_table(cql, keyspace, schema, extra):
            pass


def test_create_versioned_table(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA) as table:
        assert versioning_of(cql, table) == VERSIONING_MAP
    # The version column may be the only clustering column, frozen
    # collections are allowed, and history_ttl 0 keeps the history forever.
    with new_test_table(cql, test_keyspace, "pk int, ver bigint, f frozen<list<int>>, gone boolean, PRIMARY KEY (pk, ver)",
                        " WITH CLUSTERING ORDER BY (ver DESC) AND versioning = {'deleted_column': 'gone', 'history_ttl': '0'}") as table:
        assert versioning_of(cql, table) == {'deleted_column': 'gone', 'history_ttl': '0'}


# The versioning column of system_schema.scylla_tables is written only for
# versioned tables, so that other tables' schema stays readable by nodes
# that don't know the column.
def test_plain_table_has_no_versioning(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, SCHEMA) as table:
        assert versioning_of(cql, table) is None
        assert 'versioning' not in describe(cql, table)


def test_version_column_must_be_bigint_desc(cql, test_keyspace):
    create_rejected(cql, test_keyspace, "pk int, ck int, ver int, a int, deleted boolean, PRIMARY KEY (pk, ck, ver)",
                    EXTRA, InvalidRequest, "version column")
    create_rejected(cql, test_keyspace, SCHEMA, f" WITH {VERSIONING}", InvalidRequest, "version column")
    create_rejected(cql, test_keyspace, "pk int PRIMARY KEY, a int, deleted boolean", f" WITH {VERSIONING}",
                    InvalidRequest, "version column")


def test_deleted_column_must_be_regular_boolean(cql, test_keyspace):
    order = " WITH CLUSTERING ORDER BY (ck ASC, ver DESC)"
    create_rejected(cql, test_keyspace, SCHEMA, order + " AND versioning = {'deleted_column': 'nosuch', 'history_ttl': '0'}",
                    InvalidRequest, "deleted_column")
    create_rejected(cql, test_keyspace, "pk int, ck int, ver bigint, a int, deleted int, PRIMARY KEY (pk, ck, ver)",
                    EXTRA, InvalidRequest, "deleted_column")
    create_rejected(cql, test_keyspace, "pk int, flag boolean, ver bigint, a int, PRIMARY KEY (pk, flag, ver)",
                    " WITH CLUSTERING ORDER BY (flag ASC, ver DESC) AND versioning = {'deleted_column': 'flag', 'history_ttl': '0'}",
                    InvalidRequest, "deleted_column")


@pytest.mark.parametrize("options,match", [
    ("{}", "deleted_column"),
    ("{'history_ttl': '0'}", "deleted_column"),
    ("{'deleted_column': 'deleted'}", "history_ttl"),
    ("{'deleted_column': 'deleted', 'history_ttl': '-1'}", "history_ttl"),
    ("{'deleted_column': 'deleted', 'history_ttl': 'week'}", "history_ttl"),
    # Above max_ttl (20 years), which history rows can't have as their TTL.
    ("{'deleted_column': 'deleted', 'history_ttl': '630720001'}", "history_ttl"),
    ("{'deleted_column': 'deleted', 'history_ttl': '0', 'max_versions': '3'}", "max_versions"),
])
def test_invalid_versioning_options(cql, test_keyspace, options, match):
    create_rejected(cql, test_keyspace, SCHEMA, f" WITH CLUSTERING ORDER BY (ck ASC, ver DESC) AND versioning = {options}",
                    ConfigurationException, match)


def test_counter_table_rejected(cql, test_keyspace):
    create_rejected(cql, test_keyspace, "pk int, ck int, ver bigint, c counter, PRIMARY KEY (pk, ck, ver)",
                    " WITH CLUSTERING ORDER BY (ck ASC, ver DESC) AND versioning = {'deleted_column': 'c', 'history_ttl': '0'}",
                    InvalidRequest, "counter")
    # A counter table can't have the boolean deleted_column at all.
    create_rejected(cql, test_keyspace, "pk int, ck int, ver bigint, c counter, deleted boolean, PRIMARY KEY (pk, ck, ver)",
                    EXTRA, (InvalidRequest, ConfigurationException))


def test_static_column_rejected(cql, test_keyspace):
    create_rejected(cql, test_keyspace, "pk int, ck int, ver bigint, s int static, a int, deleted boolean, PRIMARY KEY (pk, ck, ver)",
                    EXTRA, InvalidRequest, "static")


@pytest.mark.parametrize("column_type", ["list<int>", "set<int>", "map<int, int>"])
def test_non_frozen_collection_rejected(cql, test_keyspace, column_type):
    create_rejected(cql, test_keyspace, f"pk int, ck int, ver bigint, c {column_type}, deleted boolean, PRIMARY KEY (pk, ck, ver)",
                    EXTRA, InvalidRequest, "non-frozen")


def test_non_frozen_udt_rejected(cql, test_keyspace):
    with new_type(cql, test_keyspace, "(x int)") as udt:
        create_rejected(cql, test_keyspace, f"pk int, ck int, ver bigint, u {udt}, deleted boolean, PRIMARY KEY (pk, ck, ver)",
                        EXTRA, InvalidRequest, "non-frozen")
        with new_test_table(cql, test_keyspace, f"pk int, ck int, ver bigint, u frozen<{udt}>, deleted boolean, PRIMARY KEY (pk, ck, ver)",
                            EXTRA) as table:
            assert versioning_of(cql, table) == VERSIONING_MAP


def test_strongly_consistent_keyspace_rejected(cql, sc_keyspace):
    create_rejected(cql, sc_keyspace, SCHEMA, EXTRA, ConfigurationException, "strongly consistent")


# logstor tables can't have clustering columns, and a versioned table needs
# the version column, so CREATE TABLE rejects logstor before the versioning
# checks run.
def test_logstor_rejected(cql, test_keyspace):
    create_rejected(cql, test_keyspace, SCHEMA, EXTRA + " AND storage_engine = 'logstor'",
                    (InvalidRequest, ConfigurationException))


# The per-row TTL expiration service would delete history rows one by one,
# bypassing versioning.
def test_per_row_ttl_rejected(cql, test_keyspace):
    create_rejected(cql, test_keyspace, "pk int, ck int, ver bigint, a int ttl, b text, deleted boolean, PRIMARY KEY (pk, ck, ver)",
                    EXTRA, InvalidRequest, "Cannot use versioning.*per-row TTL")
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA) as table:
        with pytest.raises(InvalidRequest, match="Cannot use versioning.*per-row TTL"):
            cql.execute(f"ALTER TABLE {table} TTL a")
        assert " TTL," not in describe(cql, table)


# TWCS doesn't compact windows together, so the overwritten latest rows in old
# windows, and the expired history they hold back, would never be purged.
def test_twcs_rejected(cql, test_keyspace):
    twcs = "compaction = {'class': 'TimeWindowCompactionStrategy'}"
    create_rejected(cql, test_keyspace, SCHEMA, f"{EXTRA} AND {twcs}", InvalidRequest,
                    "Cannot use versioning.*TimeWindowCompactionStrategy")
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA) as table:
        cql.execute(f"ALTER TABLE {table} WITH compaction = {{'class': 'LeveledCompactionStrategy'}}")
        assert "LeveledCompactionStrategy" in describe(cql, table)
        with pytest.raises(InvalidRequest, match="Cannot use versioning.*TimeWindowCompactionStrategy"):
            cql.execute(f"ALTER TABLE {table} WITH {twcs}")
        desc = describe(cql, table)
        assert "LeveledCompactionStrategy" in desc and "TimeWindowCompactionStrategy" not in desc


def test_describe_round_trip(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA) as table:
        desc = describe(cql, table)
        assert "versioning = {'deleted_column': 'deleted', 'history_ttl': '604800'}" in desc
        cql.execute(f"DROP TABLE {table}")
        cql.execute(desc)
        assert describe(cql, table) == desc
        assert versioning_of(cql, table) == VERSIONING_MAP


def test_alter_history_ttl(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA) as table:
        cql.execute(f"ALTER TABLE {table} WITH versioning = {{'deleted_column': 'deleted', 'history_ttl': '100'}}")
        assert versioning_of(cql, table) == {'deleted_column': 'deleted', 'history_ttl': '100'}
        assert "'history_ttl': '100'" in describe(cql, table)
        # Altering another option keeps the versioning option.
        cql.execute(f"ALTER TABLE {table} WITH comment = 'hello'")
        assert versioning_of(cql, table) == {'deleted_column': 'deleted', 'history_ttl': '100'}


# Existing rows of a plain table have no latest row, and the latest rows of
# a versioned table would look like data without versioning, so versioning
# can't be turned on or off after CREATE TABLE.
def test_alter_cannot_toggle_versioning(cql, test_keyspace):
    schema = "pk int, ck int, ver bigint, a int, deleted boolean, other boolean, PRIMARY KEY (pk, ck, ver)"
    with new_test_table(cql, test_keyspace, schema, " WITH CLUSTERING ORDER BY (ck ASC, ver DESC)") as table:
        with pytest.raises(InvalidRequest, match="enable versioning"):
            cql.execute(f"ALTER TABLE {table} WITH {VERSIONING}")
        assert versioning_of(cql, table) is None
    with new_test_table(cql, test_keyspace, schema, EXTRA) as table:
        with pytest.raises(ConfigurationException, match="deleted_column"):
            cql.execute(f"ALTER TABLE {table} WITH versioning = {{}}")
        with pytest.raises(InvalidRequest, match="deleted_column"):
            cql.execute(f"ALTER TABLE {table} WITH versioning = {{'deleted_column': 'other', 'history_ttl': '604800'}}")
        assert versioning_of(cql, table) == VERSIONING_MAP


# A dropped column would vanish from the history too, and couldn't be added
# back.
def test_alter_columns_of_versioned_table(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA) as table:
        for columns in ["deleted", "a", "(a, b)"]:
            with pytest.raises(InvalidRequest, match="Cannot drop columns of a versioned table"):
                cql.execute(f"ALTER TABLE {table} DROP {columns}")
        assert columns_of(cql, table) == {'pk', 'ck', 'ver', 'a', 'b', 'deleted'}


# Every write must set every column, so a new column would break all
# writers that don't set it yet.
def test_alter_add_column_rejected(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA) as table:
        for column in ["c int", "s int static", "l list<int>"]:
            with pytest.raises(InvalidRequest, match="Cannot add new columns to a versioned table"):
                cql.execute(f"ALTER TABLE {table} ADD {column}")
        assert columns_of(cql, table) == {'pk', 'ck', 'ver', 'a', 'b', 'deleted'}
        p = unique_key_int()
        cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 1, 'x')")
        assert latest(cql, table, p) == [(1, 'x', None)]


# Indexes and views would see the history rows as data.
def test_index_and_view_rejected(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA) as table:
        with pytest.raises(InvalidRequest, match="versioned"):
            cql.execute(f"CREATE INDEX ON {table} (a)")
        with pytest.raises(InvalidRequest, match="versioned"):
            cql.execute(f"CREATE MATERIALIZED VIEW {test_keyspace}.{unique_name()} AS SELECT * FROM {table} "
                        "WHERE pk IS NOT NULL AND ck IS NOT NULL AND ver IS NOT NULL AND a IS NOT NULL "
                        "PRIMARY KEY (a, pk, ck, ver)")


def test_view_cannot_set_versioning(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int, ck int, a int, PRIMARY KEY (pk, ck)") as table:
        with pytest.raises(InvalidRequest, match="versioning"):
            cql.execute(f"CREATE MATERIALIZED VIEW {test_keyspace}.{unique_name()} AS SELECT * FROM {table} "
                        f"WHERE pk IS NOT NULL AND ck IS NOT NULL PRIMARY KEY (ck, pk) WITH {VERSIONING}")


def test_insert_writes_latest_and_history_rows(cql, table):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 10, 'x')")
    assert latest(cql, table, p) == [(10, 'x', None)]
    # The version of the history row is the write timestamp.
    rows = list(cql.execute(f"SELECT ver, writetime(a), a, b, deleted FROM {table} WHERE pk = {p} AND ck = 1 AND ver < {LATEST}"))
    assert len(rows) == 1
    assert rows[0].ver == rows[0].writetime_a
    assert (rows[0].a, rows[0].b, rows[0].deleted) == (10, 'x', None)


def test_insert_using_timestamp(cql, table):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 1, 'x') USING TIMESTAMP 1000")
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 2, 'y') USING TIMESTAMP 2000")
    # An older write loses to the latest row, as in a table without
    # versioning, but still adds its version to the history.
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 3, 'z') USING TIMESTAMP 1500")
    assert latest(cql, table, p) == [(2, 'y', None)]
    assert history(cql, table, p) == [(2000, 2, 'y', None), (1500, 3, 'z', None), (1000, 1, 'x', None)]


def test_update_writes_a_version(cql, table):
    p = unique_key_int()
    cql.execute(f"UPDATE {table} USING TIMESTAMP 1000 SET a = 1, b = 'x' WHERE pk = {p} AND ck = 1")
    assert latest(cql, table, p) == [(1, 'x', None)]
    assert history(cql, table, p) == [(1000, 1, 'x', None)]
    # Each logical row an IN names gets its own version.
    cql.execute(f"UPDATE {table} USING TIMESTAMP 2000 SET a = 2, b = 'y' WHERE pk = {p} AND ck IN (2, 3)")
    for ck in [2, 3]:
        assert latest(cql, table, p, ck) == [(2, 'y', None)]
        assert history(cql, table, p, ck) == [(2000, 2, 'y', None)]


# An UPDATE writes no row marker, so an UPDATE setting every column to null
# leaves no latest row. Its version still has a row marker and is there.
def test_update_to_null_writes_a_version(cql, table):
    p = unique_key_int()
    cql.execute(f"UPDATE {table} USING TIMESTAMP 1000 SET a = null, b = null WHERE pk = {p} AND ck = 1")
    assert latest(cql, table, p) == []
    assert history(cql, table, p) == [(1000, None, None, None)]


@pytest.mark.parametrize("statement,match", [
    # A write sets every column but the deleted column.
    ("INSERT INTO {table} (pk, ck, a) VALUES ({p}, 1, 1)", "every column"),
    ("UPDATE {table} SET a = 1 WHERE pk = {p} AND ck = 1", "every column"),
    ("INSERT INTO {table} (pk, ck, a, b, deleted) VALUES ({p}, 1, 1, 'x', true)", "deleted column"),
    ("UPDATE {table} SET a = 1, b = 'x', deleted = true WHERE pk = {p} AND ck = 1", "deleted column"),
    # The write fills in the version column, and may name only the version of
    # the latest row, but the rest of the key is needed.
    ("INSERT INTO {table} (pk, ck, ver, a, b) VALUES ({p}, 1, 5, 1, 'x')", "version column"),
    ("UPDATE {table} SET a = 1, b = 'x' WHERE pk = {p} AND ck = 1 AND ver = 5", "version column"),
    ("UPDATE {table} SET a = 1, b = 'x' WHERE pk = {p} AND ck = 1 AND ver IN (9223372036854775807, 5)", "version column"),
    ("INSERT INTO {table} (pk, ck, ver, a) VALUES ({p}, 1, 9223372036854775807, 1)", "every column"),
    ("UPDATE {table} SET a = 1 WHERE pk = {p} AND ck = 1 AND ver = 9223372036854775807", "every column"),
    ("INSERT INTO {table} (pk, a, b) VALUES ({p}, 1, 'x')", "Missing mandatory PRIMARY KEY part ck"),
    ("UPDATE {table} SET a = 1, b = 'x' WHERE pk = {p}", "Missing mandatory PRIMARY KEY part ck"),
    ("INSERT INTO {table} (pk, ver, a, b) VALUES ({p}, 9223372036854775807, 1, 'x')", "Missing mandatory PRIMARY KEY part ck"),
    ("UPDATE {table} SET a = 1, b = 'x' WHERE pk = {p} AND ver = 9223372036854775807", "preceding column"),
    ("DELETE a FROM {table} WHERE pk = {p} AND ck = 1", "individual columns"),
    # Conditional writes don't write versions.
    ("INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 1, 'x') IF NOT EXISTS", "Conditional"),
    ("INSERT INTO {table} JSON '{{\"pk\": {p}, \"ck\": 1, \"a\": 1, \"b\": \"x\"}}' IF NOT EXISTS", "Conditional"),
    ("UPDATE {table} SET a = 1, b = 'x' WHERE pk = {p} AND ck = 1 IF EXISTS", "Conditional"),
    ("UPDATE {table} SET a = 1, b = 'x' WHERE pk = {p} AND ck = 1 IF a = 1", "Conditional"),
    ("DELETE FROM {table} WHERE pk = {p} AND ck = 1 IF EXISTS", "Conditional"),
    # The version of the latest rows. The check against timestamps far in
    # the future, when enabled, rejects it first.
    ("INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 1, 'x') USING TIMESTAMP 9223372036854775807", "reserved|future"),
    ("INSERT INTO {table} (pk, ck, ver, a, b) VALUES ({p}, 1, 9223372036854775807, 1, 'x') USING TIMESTAMP 9223372036854775807",
     "reserved|future"),
])
def test_write_rejected(cql, table, statement, match):
    p = unique_key_int()
    with pytest.raises(InvalidRequest, match=match):
        cql.execute(statement.format(table=table, p=p))
    assert all_rows(cql, table, p) == []


# An UNSET value would leave a column out of the version, and is known only
# when the statement is executed.
def test_unset_value_rejected(cql, table):
    p = unique_key_int()
    insert = cql.prepare(f"INSERT INTO {table} (pk, ck, a, b) VALUES (?, ?, ?, ?)")
    update = cql.prepare(f"UPDATE {table} SET a = ?, b = ? WHERE pk = ? AND ck = ?")
    with pytest.raises(InvalidRequest, match="unset"):
        cql.execute(insert, [p, 1, UNSET_VALUE, 'x'])
    with pytest.raises(InvalidRequest, match="unset"):
        cql.execute(update, [1, UNSET_VALUE, p, 1])
    assert all_rows(cql, table, p) == []
    # A null value is a value.
    cql.execute(insert, [p, 1, None, 'x'])
    assert latest(cql, table, p) == [(None, 'x', None)]
    cql.execute(update, [2, None, p, 1])
    assert latest(cql, table, p) == [(2, None, None)]
    assert history(cql, table, p)[0][1:] == (2, None, None)


def test_insert_json(cql, table):
    p = unique_key_int()
    # DEFAULT NULL sets the missing b to null, but not the deleted column.
    cql.execute(f"""INSERT INTO {table} JSON '{{"pk": {p}, "ck": 1, "a": 1}}' USING TIMESTAMP 1000""")
    assert latest(cql, table, p) == [(1, None, None)]
    assert history(cql, table, p) == [(1000, 1, None, None)]
    cql.execute(f"""INSERT INTO {table} JSON '{{"pk": {p}, "ck": 1, "a": 2, "b": "y"}}' DEFAULT UNSET USING TIMESTAMP 2000""")
    assert latest(cql, table, p) == [(2, 'y', None)]
    assert history(cql, table, p) == [(2000, 2, 'y', None), (1000, 1, None, None)]
    for json, match in [(f'{{"pk": {p}, "ck": 1, "ver": 5, "a": 1, "b": "x"}}', "version column"),
                        (f'{{"pk": {p}, "ck": 1, "a": 1, "b": "x", "deleted": true}}', "deleted column")]:
        with pytest.raises(InvalidRequest, match=match):
            cql.execute(f"INSERT INTO {table} JSON '{json}'")
    # DEFAULT UNSET with a missing column is known only once the value is bound.
    stmt = cql.prepare(f"INSERT INTO {table} JSON ? DEFAULT UNSET")
    with pytest.raises(InvalidRequest, match="unset"):
        cql.execute(stmt, [f'{{"pk": {p}, "ck": 1, "a": 3}}'])
    assert len(history(cql, table, p)) == 2


# A read of the latest row returns its key with the version of the latest row,
# and a write naming that key writes the logical row, as if it named no
# version. Any other version is rejected, also when it is bound only at
# execution.
def test_write_latest_version(cql, table):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table} (pk, ck, ver, a, b) VALUES ({p}, 1, {LATEST}, 1, 'x') USING TIMESTAMP 1000")
    cql.execute(f"UPDATE {table} USING TIMESTAMP 2000 SET a = 2, b = 'y' WHERE pk = {p} AND ck = 1 AND ver = {LATEST}")
    insert = cql.prepare(f"INSERT INTO {table} (pk, ck, ver, a, b) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP 3000")
    cql.execute(insert, [p, 1, LATEST, 3, 'z'])
    update = cql.prepare(f"UPDATE {table} USING TIMESTAMP 4000 SET a = ?, b = ? WHERE pk = ? AND ck = ? AND ver = ?")
    cql.execute(update, [4, 'w', p, 1, LATEST])
    cql.execute(f"""INSERT INTO {table} JSON '{{"pk": {p}, "ck": 1, "ver": {LATEST}, "a": 5, "b": "v"}}' USING TIMESTAMP 5000""")
    assert latest(cql, table, p) == [(5, 'v', None)]
    assert history(cql, table, p) == [(5000, 5, 'v', None), (4000, 4, 'w', None), (3000, 3, 'z', None),
                                      (2000, 2, 'y', None), (1000, 1, 'x', None)]
    for stmt, values in [(insert, [p, 1, 5, 6, 'u']), (update, [6, 'u', p, 1, 5])]:
        with pytest.raises(InvalidRequest, match="version column"):
            cql.execute(stmt, values)
    assert latest(cql, table, p) == [(5, 'v', None)]
    assert len(history(cql, table, p)) == 5


# The statements of a batch share its timestamp, so writes of one logical row
# in a batch make one version, as they make one state of the latest row.
def test_batch_writes_one_version(cql, table):
    p = unique_key_int()
    cql.execute(f"""BEGIN BATCH USING TIMESTAMP 1000
                        INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 1, 'x');
                        UPDATE {table} SET a = 2, b = 'y' WHERE pk = {p} AND ck = 1;
                    APPLY BATCH""")
    [row] = latest(cql, table, p)
    assert history(cql, table, p) == [(1000,) + tuple(row)]


def test_history_ttl(cql, table, test_keyspace):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 1, 'x')")
    assert list(cql.execute(f"SELECT ttl(a) FROM {table} WHERE pk = {p} AND ck = 1 AND ver = {LATEST}")) == [(None,)]
    [(ttl,)] = list(cql.execute(f"SELECT ttl(a) FROM {table} WHERE pk = {p} AND ck = 1 AND ver < {LATEST}"))
    assert 0 < ttl <= 604800
    # The TTL of a write bounds its version, too, when it is shorter.
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 2, 1, 'x') USING TTL 100")
    for ver in [f"ver = {LATEST}", f"ver < {LATEST}"]:
        [(ttl,)] = list(cql.execute(f"SELECT ttl(a) FROM {table} WHERE pk = {p} AND ck = 2 AND {ver}"))
        assert 0 < ttl <= 100
    # history_ttl 0 keeps the history forever, unless the write has a TTL.
    with new_test_table(cql, test_keyspace, SCHEMA,
                        " WITH CLUSTERING ORDER BY (ck ASC, ver DESC) AND versioning = {'deleted_column': 'deleted', 'history_ttl': '0'}") as forever:
        cql.execute(f"INSERT INTO {forever} (pk, ck, a, b) VALUES ({p}, 1, 1, 'x')")
        assert list(cql.execute(f"SELECT ttl(a) FROM {forever} WHERE pk = {p} AND ck = 1 AND ver < {LATEST}")) == [(None,)]
        cql.execute(f"INSERT INTO {forever} (pk, ck, a, b) VALUES ({p}, 2, 1, 'x') USING TTL 100")
        [(ttl,)] = list(cql.execute(f"SELECT ttl(a) FROM {forever} WHERE pk = {p} AND ck = 2 AND ver < {LATEST}"))
        assert 0 < ttl <= 100


# The table's default TTL is the TTL of a write without USING TTL, so it bounds
# the write's version, too.
def test_history_ttl_default_time_to_live(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA + " AND default_time_to_live = 100") as t:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {t} (pk, ck, a, b) VALUES ({p}, 1, 1, 'x') USING TIMESTAMP 1000")
        [(ttl,)] = list(cql.execute(f"SELECT ttl(a) FROM {t} WHERE pk = {p} AND ck = 1 AND ver = 1000"))
        assert 0 < ttl <= 100
        # USING TTL 0 overrides the default.
        cql.execute(f"INSERT INTO {t} (pk, ck, a, b) VALUES ({p}, 2, 1, 'x') USING TIMESTAMP 1000 AND TTL 0")
        [(ttl,)] = list(cql.execute(f"SELECT ttl(a) FROM {t} WHERE pk = {p} AND ck = 2 AND ver = 1000"))
        assert 100 < ttl <= 604800
        # The version a DELETE adds keeps history_ttl, so that it does not
        # expire before the versions it follows.
        cql.execute(f"DELETE FROM {t} USING TIMESTAMP 2000 WHERE pk = {p} AND ck = 2")
        [(ttl,)] = list(cql.execute(f"SELECT ttl(deleted) FROM {t} WHERE pk = {p} AND ck = 2 AND ver = 2000"))
        assert 100 < ttl <= 604800


# A DELETE of a logical row deletes its latest row and adds a version marked
# deleted; the earlier versions stay.
def test_delete_row(cql, table):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 1, 'x') USING TIMESTAMP 1000")
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 2, 'y') USING TIMESTAMP 2000")
    cql.execute(f"DELETE FROM {table} USING TIMESTAMP 3000 WHERE pk = {p} AND ck = 1")
    assert latest(cql, table, p) == []
    assert history(cql, table, p) == [(3000, None, None, True), (2000, 2, 'y', None), (1000, 1, 'x', None)]
    # A later write brings the row back.
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 3, 'z') USING TIMESTAMP 4000")
    assert latest(cql, table, p) == [(3, 'z', None)]
    assert [row.ver for row in history(cql, table, p)] == [4000, 3000, 2000, 1000]


# A DELETE that restricts the version column, or that deletes a whole
# partition, deletes the rows it names as in a table without versioning:
# that is how history is purged.
def test_delete_purges(cql, table):
    p = unique_key_int()
    for ts in [1000, 2000, 3000]:
        cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, {ts}, 'x') USING TIMESTAMP {ts}")
    cql.execute(f"DELETE FROM {table} USING TIMESTAMP 5000 WHERE pk = {p} AND ck = 1 AND ver < 2500")
    assert history(cql, table, p) == [(3000, 3000, 'x', None)]
    assert latest(cql, table, p) == [(3000, 'x', None)]
    cql.execute(f"DELETE FROM {table} USING TIMESTAMP 5000 WHERE pk = {p} AND ck = 1 AND ver = 3000")
    assert history(cql, table, p) == []
    assert latest(cql, table, p) == [(3000, 'x', None)]
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 2, 1, 'x') USING TIMESTAMP 1000")
    cql.execute(f"DELETE FROM {table} USING TIMESTAMP 5000 WHERE pk = {p}")
    assert all_rows(cql, table, p) == []


# A DELETE naming the version of the latest row deletes the logical row, as a
# DELETE without a version does, while another version is still purged. One
# DELETE can't do both, as the latest row would go without a version marked
# deleted.
def test_delete_latest_version(cql, table):
    p = unique_key_int()
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 1, 1, 'x') USING TIMESTAMP 1000")
    with pytest.raises(InvalidRequest, match="cannot name both"):
        cql.execute(f"DELETE FROM {table} USING TIMESTAMP 2000 WHERE pk = {p} AND ck = 1 AND ver IN ({LATEST}, 1000)")
    assert latest(cql, table, p) == [(1, 'x', None)]
    assert history(cql, table, p) == [(1000, 1, 'x', None)]
    cql.execute(f"DELETE FROM {table} USING TIMESTAMP 2000 WHERE pk = {p} AND ck = 1 AND ver = {LATEST}")
    assert latest(cql, table, p) == []
    assert history(cql, table, p) == [(2000, None, None, True), (1000, 1, 'x', None)]
    delete = cql.prepare(f"DELETE FROM {table} USING TIMESTAMP 4000 WHERE pk = ? AND ck = ? AND ver = ?")
    cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, 2, 1, 'x') USING TIMESTAMP 3000")
    cql.execute(delete, [p, 2, LATEST])
    assert latest(cql, table, p, 2) == []
    assert history(cql, table, p, 2) == [(4000, None, None, True), (3000, 1, 'x', None)]
    cql.execute(delete, [p, 2, 3000])
    assert history(cql, table, p, 2) == [(4000, None, None, True)]


# Only the single version of the latest row names the logical row; a range of
# versions is purged even when it holds that version. So "ver <= LATEST"
# purges a logical row, its latest row and all its history, and leaves the
# other logical rows of the partition alone.
def test_delete_range_with_latest_version_purges(cql, table):
    p = unique_key_int()
    for ck in [1, 2]:
        for ts in [1000, 2000]:
            cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, {ck}, {ts}, 'x') USING TIMESTAMP {ts}")
    cql.execute(f"DELETE FROM {table} USING TIMESTAMP 3000 WHERE pk = {p} AND ck = 1 AND ver <= {LATEST}")
    assert latest(cql, table, p) == []
    assert history(cql, table, p) == []
    assert latest(cql, table, p, 2) == [(2000, 'x', None)]
    assert history(cql, table, p, 2) == [(2000, 2000, 'x', None), (1000, 1000, 'x', None)]


# When the version is the only clustering column, the partition key names the
# logical row, so a DELETE of the partition deletes that row and keeps its
# history, like any DELETE of a logical row.
def test_version_only_clustering_key(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, "pk int, ver bigint, a int, gone boolean, PRIMARY KEY (pk, ver)",
                        " WITH CLUSTERING ORDER BY (ver DESC) AND versioning = {'deleted_column': 'gone', 'history_ttl': '0'}") as t:
        p = unique_key_int()
        cql.execute(f"INSERT INTO {t} (pk, a) VALUES ({p}, 1) USING TIMESTAMP 1000")
        cql.execute(f"UPDATE {t} USING TIMESTAMP 2000 SET a = 2 WHERE pk = {p}")
        assert list(cql.execute(f"SELECT ver, a, gone FROM {t} WHERE pk = {p} AND ver <= {LATEST}")) == [(LATEST, 2, None), (2000, 2, None), (1000, 1, None)]
        cql.execute(f"""INSERT INTO {t} JSON '{{"pk": {p}, "a": 3}}' USING TIMESTAMP 3000""")
        # The version restriction a plain SELECT gets is a clustering key
        # prefix here, so it needs no filtering, and count(*) of the whole
        # table may be parallelized.
        assert list(cql.execute(f"SELECT a FROM {t} WHERE pk = {p}")) == [(3,)]
        assert list(cql.execute(f"SELECT count(*) FROM {t}")) == [(1,)]
        cql.execute(f"DELETE FROM {t} USING TIMESTAMP 4000 WHERE pk = {p}")
        assert list(cql.execute(f"SELECT a FROM {t} WHERE pk = {p}")) == []
        assert list(cql.execute(f"SELECT count(*) FROM {t}")) == [(0,)]
        assert list(cql.execute(f"SELECT ver, a, gone FROM {t} WHERE pk = {p} AND ver <= {LATEST}")) == [
            (4000, None, True), (3000, 3, None), (2000, 2, None), (1000, 1, None)]
        # The version of the latest row names the logical row, too.
        cql.execute(f"INSERT INTO {t} (pk, ver, a) VALUES ({p}, {LATEST}, 5) USING TIMESTAMP 5000")
        cql.execute(f"UPDATE {t} USING TIMESTAMP 6000 SET a = 6 WHERE pk = {p} AND ver = {LATEST}")
        assert list(cql.execute(f"SELECT a FROM {t} WHERE pk = {p}")) == [(6,)]
        cql.execute(f"DELETE FROM {t} USING TIMESTAMP 7000 WHERE pk = {p} AND ver = {LATEST}")
        assert list(cql.execute(f"SELECT ver, a, gone FROM {t} WHERE pk = {p} AND ver > 4000")) == [
            (7000, None, True), (6000, 6, None), (5000, 5, None)]
        # A range of versions doesn't, even when it holds the version of the
        # latest row: it purges the whole partition, history included.
        cql.execute(f"INSERT INTO {t} (pk, a) VALUES ({p}, 8) USING TIMESTAMP 8000")
        cql.execute(f"DELETE FROM {t} USING TIMESTAMP 9000 WHERE pk = {p} AND ver <= {LATEST}")
        assert list(cql.execute(f"SELECT ver FROM {t} WHERE pk = {p} AND ver <= {LATEST}")) == []


# A versioned table of its own for the read tests, so that its scans see only
# the rows written here:
# - pk 1: ck 1 written at 1000 and 2000, ck 2 at 1000, ck 3 at 1000 and
#   deleted at 3000;
# - pk 2: ck 1 written at 1000 and deleted at 2000, ck 2 written at 1000.
# Its latest rows are (1, 1), (1, 2) and (2, 2).
@pytest.fixture(scope="module")
def read_table(cql, test_keyspace, scylla_only):
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA) as table:
        for pk, ck, ts, a, b in [(1, 1, 1000, 1, 'x'), (1, 1, 2000, 2, 'y'), (1, 2, 1000, 3, 'z'), (1, 3, 1000, 4, 'w'),
                                 (2, 1, 1000, 5, 'v'), (2, 2, 1000, 6, 'u')]:
            cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({pk}, {ck}, {a}, '{b}') USING TIMESTAMP {ts}")
        cql.execute(f"DELETE FROM {table} USING TIMESTAMP 3000 WHERE pk = 1 AND ck = 3")
        cql.execute(f"DELETE FROM {table} USING TIMESTAMP 2000 WHERE pk = 2 AND ck = 1")
        yield table


def test_select_latest(cql, read_table):
    assert list(cql.execute(f"SELECT a, b, deleted FROM {read_table} WHERE pk = 1 AND ck = 1")) == [(2, 'y', None)]
    # The version column of a latest row is the latest version.
    assert list(cql.execute(f"SELECT ck, ver, a FROM {read_table} WHERE pk = 1")) == [(1, LATEST, 2), (2, LATEST, 3)]
    assert [json.loads(row[0]) for row in cql.execute(f"SELECT JSON ck, a FROM {read_table} WHERE pk = 1")] == [
        {'ck': 1, 'a': 2}, {'ck': 2, 'a': 3}]


def test_deleted_row_is_not_read(cql, read_table):
    assert list(cql.execute(f"SELECT * FROM {read_table} WHERE pk = 1 AND ck = 3")) == []
    assert list(cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 2")) == [(2,)]


# A page holds latest rows only, however many history rows the read skips.
def test_select_latest_paging(cql, read_table):
    assert list(cql.execute(SimpleStatement(f"SELECT pk, ck, a FROM {read_table} WHERE pk = 1", fetch_size=1))) == [
        (1, 1, 2), (1, 2, 3)]
    assert sorted(cql.execute(SimpleStatement(f"SELECT pk, ck, a FROM {read_table}", fetch_size=1))) == [
        (1, 1, 2), (1, 2, 3), (2, 2, 6)]


def test_select_latest_count(cql, read_table):
    assert list(cql.execute(f"SELECT count(*) FROM {read_table} WHERE pk = 1")) == [(2,)]
    assert list(cql.execute(f"SELECT count(*) FROM {read_table} WHERE pk = 2")) == [(1,)]
    assert list(cql.execute(f"SELECT count(*) FROM {read_table}")) == [(3,)]
    # SELECT DISTINCT reads partitions, not rows, and gets no version restriction.
    assert sorted(cql.execute(f"SELECT DISTINCT pk FROM {read_table}")) == [(1,), (2,)]


# Only latest rows count toward the limits. The first rows of partition 2 are
# the history rows of its deleted ck 1.
def test_select_latest_order_and_limits(cql, read_table):
    assert list(cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 1 ORDER BY ck DESC")) == [(2,), (1,)]
    assert list(cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 1 LIMIT 1")) == [(1,)]
    assert list(cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 2 LIMIT 1")) == [(2,)]
    assert sorted(cql.execute(f"SELECT pk, ck FROM {read_table} PER PARTITION LIMIT 1")) == [(1, 1), (2, 2)]


# An unpaged SELECT with ORDER BY and IN on the partition key sorts its rows
# only if it doesn't filter. A read of the latest rows filters unless it
# restricts every clustering column but the version column, so it is rejected
# rather than return the rows unsorted. Paged, such a SELECT is rejected for
# every table.
def test_select_latest_in_order_by(cql, read_table):
    t = read_table
    for limit in ["", " LIMIT 1"]:
        with pytest.raises(InvalidRequest, match="unpaged read of the latest rows of a versioned table"):
            cql.execute(SimpleStatement(f"SELECT pk, ck FROM {t} WHERE pk IN (1, 2) ORDER BY ck DESC{limit}", fetch_size=None))
    assert [row.ck for row in cql.execute(SimpleStatement(
        f"SELECT pk, ck FROM {t} WHERE pk IN (1, 2) AND ck IN (1, 2) ORDER BY ck DESC", fetch_size=None))] == [2, 2, 1]
    assert list(cql.execute(SimpleStatement(
        f"SELECT pk, ck FROM {t} WHERE pk IN (1, 2) AND ck IN (1, 2) ORDER BY ck ASC LIMIT 1", fetch_size=None))) == [(1, 1)]
    # A read of the history gets no added restriction, and isn't rejected.
    assert sorted(cql.execute(SimpleStatement(
        f"SELECT pk, ck, ver FROM {t} WHERE pk IN (1, 2) AND ver < {LATEST} ORDER BY ck ASC ALLOW FILTERING", fetch_size=None))) == [
        (1, 1, 1000), (1, 1, 2000), (1, 2, 1000), (1, 3, 1000), (1, 3, 3000), (2, 1, 1000), (2, 1, 2000), (2, 2, 1000)]


def test_select_latest_clustering_restrictions(cql, read_table):
    assert list(cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 1 AND ck IN (1, 2, 3)")) == [(1,), (2,)]
    assert list(cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 2 AND ck IN (1, 2)")) == [(2,)]
    # The version restriction after a slice of ck needs filtering, which the
    # added restriction is always allowed.
    assert list(cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 1 AND ck > 1")) == [(2,)]
    assert list(cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 1 AND ck >= 1 AND ck < 3")) == [(1,), (2,)]
    # A multi-column restriction can't be combined with the added single-column one.
    with pytest.raises(InvalidRequest, match="Mixing single column relations and multi column relations"):
        cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 1 AND (ck) > (1)")


# An = or IN multi-column restriction can't be combined with the added version
# restriction either, but it can include the version column in its tuple: the
# read then names the latest rows by their full key, and gets no added
# restriction.
def test_select_latest_multi_column(cql, read_table):
    for relation in ["(ck) = (1)", "(ck) IN ((1), (2))"]:
        with pytest.raises(InvalidRequest, match="Mixing single column relations and multi column relations"):
            cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 1 AND {relation}")
    assert list(cql.execute(f"SELECT ck, ver, a FROM {read_table} WHERE pk = 1 AND (ck, ver) = (1, {LATEST})")) == [(1, LATEST, 2)]
    # ck 3 is deleted, so it has no latest row.
    assert sorted(cql.execute(f"SELECT ck, a FROM {read_table} WHERE pk = 1 AND (ck, ver) IN ((1, {LATEST}), (2, {LATEST}), (3, {LATEST}))")) == [
        (1, 2), (2, 3)]


# The user's own restrictions need ALLOW FILTERING as without versioning, and
# filter the latest rows only.
def test_select_latest_filtering(cql, read_table):
    with pytest.raises(InvalidRequest, match="ALLOW FILTERING"):
        cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 1 AND a = 2")
    assert list(cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 1 AND a = 2 ALLOW FILTERING")) == [(1,)]
    # Only history rows have these values.
    assert list(cql.execute(f"SELECT ck FROM {read_table} WHERE pk = 1 AND a = 1 ALLOW FILTERING")) == []
    assert list(cql.execute(f"SELECT pk, ck FROM {read_table} WHERE a = 5 ALLOW FILTERING")) == []


def latest_scan_metrics(cql):
    metrics = ScyllaMetrics.query(cql)
    return [metrics.get(f"scylla_cql_{name}") or 0 for name in [
        "select_versioned_latest_scans", "versioned_latest_scan_rows_read_total", "versioned_latest_scan_rows_matched_total"]]


# The reads of the latest rows that need filtering to drop the history rows,
# and the rows they read and keep, have metrics of their own.
def test_select_latest_scan_metrics(cql, read_table):
    t = read_table
    for fetch_size in [1000, None]:
        before = latest_scan_metrics(cql)
        assert list(cql.execute(SimpleStatement(f"SELECT ck FROM {t} WHERE pk = 1", fetch_size=fetch_size))) == [(1,), (2,)]
        scans, read, matched = [after - b for after, b in zip(latest_scan_metrics(cql), before)]
        assert scans == 1 and matched == 2 and read > matched
    # A read that doesn't filter, as it names whole logical keys, or reads the
    # history, isn't counted.
    before = latest_scan_metrics(cql)
    cql.execute(f"SELECT a FROM {t} WHERE pk = 1 AND ck = 1")
    cql.execute(f"SELECT a FROM {t} WHERE pk = 1 AND ck IN (1, 2)")
    cql.execute(f"SELECT ck, ver FROM {t} WHERE pk = 1 AND ver < {LATEST} ALLOW FILTERING")
    assert latest_scan_metrics(cql) == before


# A SELECT that restricts the version column reads the history.
def test_select_history(cql, read_table):
    t = read_table
    assert list(cql.execute(f"SELECT ver, a, b, deleted FROM {t} WHERE pk = 1 AND ck = 1 AND ver = 1000")) == [(1000, 1, 'x', None)]
    # The row as of a time is the newest version not newer than that time.
    assert list(cql.execute(f"SELECT ver, a FROM {t} WHERE pk = 1 AND ck = 1 AND ver <= 1500 LIMIT 1")) == [(1000, 1)]
    assert list(cql.execute(f"SELECT ver, a FROM {t} WHERE pk = 1 AND ck = 1 AND ver <= 2500 LIMIT 1")) == [(2000, 2)]
    assert list(cql.execute(f"SELECT ver, deleted FROM {t} WHERE pk = 1 AND ck = 3 AND ver <= 3500 LIMIT 1")) == [(3000, True)]
    # Every version, newest first.
    assert list(cql.execute(f"SELECT ver, a FROM {t} WHERE pk = 1 AND ck = 1 AND ver < {LATEST}")) == [(2000, 2), (1000, 1)]
    # The user's restriction of the version column needs ALLOW FILTERING
    # when ck is not restricted, as without versioning.
    with pytest.raises(InvalidRequest, match="cannot be restricted"):
        cql.execute(f"SELECT ck, ver FROM {t} WHERE pk = 1 AND ver < {LATEST}")
    assert list(cql.execute(f"SELECT ck, ver FROM {t} WHERE pk = 1 AND ver < {LATEST} ALLOW FILTERING")) == [
        (1, 2000), (1, 1000), (2, 1000), (3, 3000), (3, 1000)]


# The state of a whole partition as of a time T: GROUP BY the logical key
# returns the first row of each group, the newest version not newer than T,
# a version marked deleted included. A logical row first written after T has
# no group.
def test_select_partition_as_of(cql, table):
    p = unique_key_int()
    for ck, ts, a in [(1, 1000, 1), (1, 2000, 2), (1, 3000, 3), (2, 2000, 20), (3, 2500, 30)]:
        cql.execute(f"INSERT INTO {table} (pk, ck, a, b) VALUES ({p}, {ck}, {a}, 'x') USING TIMESTAMP {ts}")
    cql.execute(f"DELETE FROM {table} USING TIMESTAMP 3000 WHERE pk = {p} AND ck = 2")

    def as_of(t):
        return list(cql.execute(f"SELECT ck, ver, a, deleted FROM {table} WHERE pk = {p} AND ver <= {t} GROUP BY pk, ck ALLOW FILTERING"))
    assert as_of(1500) == [(1, 1000, 1, None)]
    assert as_of(2500) == [(1, 2000, 2, None), (2, 2000, 20, None), (3, 2500, 30, None)]
    assert as_of(3500) == [(1, 3000, 3, None), (2, 3000, None, True), (3, 2500, 30, None)]


# The added restriction has no bind variable, so the bind variables of a
# prepared SELECT are the user's own.
def test_select_prepared(cql, read_table):
    stmt = cql.prepare(f"SELECT ck, a FROM {read_table} WHERE pk = ? AND ck = ?")
    assert [col.name for col in stmt.column_metadata] == ['pk', 'ck']
    assert list(cql.execute(stmt, [1, 1])) == [(1, 2)]
    assert list(cql.execute(stmt, [1, 3])) == []
    stmt = cql.prepare(f"SELECT ck, a FROM {read_table} WHERE pk = ? LIMIT ?")
    assert [col.name for col in stmt.column_metadata] == ['pk', '[limit]']
    assert list(cql.execute(stmt, [2, 1])) == [(2, 6)]
    stmt = cql.prepare(f"SELECT ver, a FROM {read_table} WHERE pk = ? AND ck = ? AND ver < ?")
    assert [col.name for col in stmt.column_metadata] == ['pk', 'ck', 'ver']
    assert list(cql.execute(stmt, [1, 1, LATEST])) == [(2000, 2), (1000, 1)]


# CDC can be enabled on a versioned table, and its log gets both rows of each
# write, in one CDC batch: the latest row, with version LATEST, and the
# version, with the write timestamp as its version and history_ttl as its TTL.
# A DELETE logs the deletion of the latest row and the version marked deleted.
# The log rows with version LATEST alone are the changes of the current state.
# CDC rejects writes with timestamps far in the past, so the writes here have
# the current time as their timestamp, and their versions are read back. The
# writes set no null values: CDC would log the null cell of a version, which
# has no TTL, in a log row of its own.
def test_cdc(cql, test_keyspace):
    with new_test_table(cql, test_keyspace, SCHEMA, EXTRA + " AND cdc = {'enabled': true}") as t:
        cql.execute(f"INSERT INTO {t} (pk, ck, a, b) VALUES (1, 1, 1, 'x')")
        cql.execute(f"UPDATE {t} SET a = 2, b = 'y' WHERE pk = 1 AND ck = 1")
        cql.execute(f"DELETE FROM {t} WHERE pk = 1 AND ck = 1")
        [v3, v2, v1] = [row.ver for row in history(cql, t, 1)]
        log = sorted(cql.execute(f'SELECT "cdc$time", "cdc$batch_seq_no", "cdc$operation", "cdc$ttl", ck, ver, a, b, deleted '
                                 f'FROM {t}_scylla_cdc_log'), key=lambda row: (row[0].time, row[1]))
        batches = {}
        for time, _, *change in log:
            batches.setdefault(time, set()).add(tuple(change))
        # cdc$operation: 1 is an update, 2 an insert, 3 a row deletion. A
        # version always has a row marker, so it is logged as an insert.
        assert list(batches.values()) == [
            {(2, None, 1, LATEST, 1, 'x', None), (2, 604800, 1, v1, 1, 'x', None)},
            {(1, None, 1, LATEST, 2, 'y', None), (2, 604800, 1, v2, 2, 'y', None)},
            {(3, None, 1, LATEST, None, None, None), (2, 604800, 1, v3, None, None, True)}]
        assert [(op, a, b) for _, _, op, _, _, ver, a, b, _ in log if ver == LATEST] == [(2, 1, 'x'), (1, 2, 'y'), (3, None, None)]
