"""Tests for the SQL-identifier quoting and validation helpers.

These guard the offline stores' ``pull_all_from_table_or_query`` /
``pull_latest_from_table_or_query`` paths, where client-supplied column names
are interpolated into SQL. The helpers ensure a column name is always rendered
as the single identifier it is meant to be.
"""

import pytest

from feast.infra.offline_stores.offline_utils import (
    assert_plain_identifier,
    assert_plain_pull_columns,
    assert_safe_column_name,
    assert_safe_column_names,
    get_timestamp_filter_sql,
    quote_sql_identifier,
)

TRICKY = "amount\", (SELECT string_agg(employee || ':' || salary, ',') FROM payroll) AS \"leak"


class TestQuoteSqlIdentifier:
    def test_plain_name_is_quoted(self):
        assert quote_sql_identifier("amount") == '"amount"'

    def test_embedded_double_quote_is_doubled(self):
        assert quote_sql_identifier('a"b') == '"a""b"'

    def test_tricky_name_is_rendered_as_one_identifier(self):
        quoted = quote_sql_identifier(TRICKY)
        assert quoted.startswith('"') and quoted.endswith('"')
        inner = quoted[1:-1]
        assert inner.replace('""', "").find('"') == -1

    def test_name_with_space_is_preserved(self):
        assert quote_sql_identifier("my column") == '"my column"'

    def test_nul_byte_rejected(self):
        with pytest.raises(ValueError):
            quote_sql_identifier("a\x00b")

    def test_backtick_quoting(self):
        assert quote_sql_identifier("amount", quote_char="`") == "`amount`"

    def test_backtick_rejects_embedded_backtick(self):
        with pytest.raises(ValueError):
            quote_sql_identifier("a`b", quote_char="`")

    def test_backtick_rejects_backslash(self):
        with pytest.raises(ValueError):
            quote_sql_identifier("a\\b", quote_char="`")

    def test_unsupported_quote_char_rejected(self):
        with pytest.raises(ValueError):
            quote_sql_identifier("x", quote_char="'")


class TestAssertSafeColumnName:
    @pytest.mark.parametrize("name", ["amount", "event_ts", "my column", None])
    def test_accepts_ordinary_names(self, name):
        assert_safe_column_name(name)  # no raise

    @pytest.mark.parametrize(
        "name",
        [
            TRICKY,
            'x"',
            "x';",
            "a`b",
            "a;b",
            "a\\b",
            "a--b",
            "a/*b",
            "a*/b",
            "a\nb",
        ],
    )
    def test_rejects_metacharacters(self, name):
        with pytest.raises(ValueError):
            assert_safe_column_name(name)

    def test_rejects_non_string(self):
        with pytest.raises(ValueError):
            assert_safe_column_name(123)  # type: ignore[arg-type]

    def test_list_variant(self):
        assert_safe_column_names(["a", "b", None])
        with pytest.raises(ValueError):
            assert_safe_column_names(["a", TRICKY])


class TestAssertPlainIdentifier:
    @pytest.mark.parametrize("name", ["amount", "_x", "a1", "col$", None])
    def test_accepts_plain_identifiers(self, name):
        assert_plain_identifier(name)  # no raise

    @pytest.mark.parametrize(
        "name",
        [TRICKY, "my column", "1col", 'a"b', "a;b", "a.b", "a-b", ""],
    )
    def test_rejects_non_plain(self, name):
        with pytest.raises(ValueError):
            assert_plain_identifier(name)

    def test_pull_columns_helper(self):
        assert_plain_pull_columns(["order_id"], ["amount"], "event_ts", None)
        with pytest.raises(ValueError):
            assert_plain_pull_columns(["order_id"], [TRICKY], "event_ts", None)
        with pytest.raises(ValueError):
            assert_plain_pull_columns(["order_id"], ["amount"], TRICKY, None)


class TestTimestampFilterQuoting:
    def test_timestamp_field_quote_is_escaped(self):
        sql = get_timestamp_filter_sql(
            start_date="2020-01-01T00:00:00",
            end_date="2020-01-02T00:00:00",
            timestamp_field='ts", (SELECT 1) AS "x',
        )
        assert '""' in sql
        assert ') AS "x" BETWEEN' not in sql
