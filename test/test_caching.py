import pytest

from sql_metadata import InvalidQueryDefinition, Parser


def test_cleared_cache():
    parser = Parser("Select * from test")
    assert parser.tables == ["test"]

    with pytest.raises(AttributeError):
        parser.query = "Select * from test2"

    assert parser._tables == ["test"]


@pytest.mark.parametrize(
    "attribute", ["tables_aliases", "with_names", "subqueries", "limit_and_offset"]
)
def test_invalid_query_raises_on_every_access(attribute):
    """The second access raises the same error as the first one."""
    parser = Parser("SELECT a FROM t WHERE b = 'unterminated")
    for _ in range(2):
        with pytest.raises(InvalidQueryDefinition, match="could not be parsed"):
            getattr(parser, attribute)
