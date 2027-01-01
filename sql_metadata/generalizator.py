"""Produce a generalised (anonymised) version of a SQL query.

Replaces string literals with ``X``, numbers with ``N``, and
multi-value ``IN (...)`` / ``VALUES (...)`` lists with ``(XYZ)`` so
that structurally identical queries can be grouped for analysis
(e.g. slow-query log aggregation).  Based on MediaWiki's
``DatabaseBase::generalizeSQL``.
"""

import re

from sqlglot.errors import TokenError
from sqlglot.tokens import Tokenizer, TokenType

from sql_metadata.comments import strip_comments


class Generalizator:
    """Produce a generalised form of a SQL query.

    Strips comments, removes string literals and numeric values, and
    collapses repeated ``LIKE`` / ``IN`` / ``VALUES`` clauses.  Designed
    for grouping structurally identical queries in monitoring and logging
    pipelines.

    Used by :attr:`Parser.generalize`, which delegates to
    :attr:`Generalizator.generalize`.

    :param sql: Raw SQL query string to generalise.
    :type sql: str
    """

    def __init__(self, sql: str = ""):
        """Initialise with the raw SQL string.

        :param sql: SQL query to generalise.
        :type sql: str
        """
        self._raw_query = sql

    # SQL queries normalization (#16)
    @staticmethod
    def _normalize_strings(sql: str) -> str:
        """Replace whole string tokens, including doubled quote escapes."""
        if "'" not in sql:
            return sql
        try:
            tokens = Tokenizer().tokenize(sql)
        except TokenError:
            # Preserve best-effort normalization of lexically malformed SQL.
            return re.sub(r"'[^\']*'", "X", sql)

        parts: list[str] = []
        previous_end = 0
        for token in tokens:
            if token.token_type in (TokenType.STRING, TokenType.NATIONAL_STRING):
                # Keep the N/n prefix, as the previous normalization did.
                start = token.start + (token.token_type == TokenType.NATIONAL_STRING)
                parts.extend((sql[previous_end:start], "X"))
                previous_end = token.end + 1
        return "".join(parts) + sql[previous_end:]

    @staticmethod
    def _normalize_likes(sql: str) -> str:
        """Normalise and collapse repeated ``LIKE`` clauses.

        Strips ``%`` wildcards and collapses consecutive
        ``or/and ... LIKE X`` clauses into a
        single instance with ``...`` suffix.

        :param sql: SQL string with LIKE clauses.
        :type sql: str
        :returns: SQL with LIKE clauses normalised.
        :rtype: str
        """
        sql = sql.replace("%", "")

        # or all_groups LIKE X or all_groups LIKE X
        found = re.finditer(r"(or|and) [^\s]+ LIKE X", sql, flags=re.IGNORECASE)
        like_matches = [m.group(0) for m in found]

        if like_matches:
            for match in set(like_matches):
                sql = re.sub(
                    r"(\s?" + re.escape(match) + ")+", " " + match + " ...", sql
                )

        return sql

    @property
    def without_comments(self) -> str:
        """Return the SQL with all comments removed.

        Delegates to :func:`strip_comments` from ``_comments.py``.

        :returns: Comment-free SQL string.
        :rtype: str
        """
        return strip_comments(self._raw_query)

    @property
    def generalize(self) -> str:
        """Return a generalised version of the SQL query.

        Applies the following transformations in order:

        1. Strip comments.
        2. Remove double-quotes.
        3. Collapse multiple spaces.
        4. Replace escaped characters.
        5. Replace string literals with ``X``.
        6. Normalise ``LIKE`` clauses.
        7. Collapse whitespace to single spaces.
        8. Replace numeric literals with ``N``.
        9. Collapse ``IN (...)`` / ``VALUES (...)`` lists to ``(XYZ)``.

        :returns: Generalised SQL string, or ``""`` for empty input.
        :rtype: str
        """
        if self._raw_query == "":
            return ""

        # MW comments
        # e.g. /* CategoryDataService::getMostVisited N.N.N.N */
        sql = self.without_comments
        sql = sql.replace('"', "")

        # multiple spaces
        sql = re.sub(r"\s{2,}", " ", sql)

        sql = re.sub(r"\\\\", "", sql)
        sql = re.sub(r"\\'", "", sql)
        sql = re.sub(r'\\"', "", sql)
        sql = self._normalize_strings(sql)
        sql = self._normalize_likes(sql)

        # All newlines, tabs, etc replaced by single space
        sql = re.sub(r"\s+", " ", sql)

        # Match identifiers first so their digits are not treated as numbers.
        sql = re.sub(r"\b([^\W\d]\w*)|-?[0-9]+", lambda m: m[1] or "N", sql)

        # WHERE foo IN ('880987','882618','708228','522330')
        # The first value may contain calls, but not the end of the list, so that a
        # one-item list is not merged with what follows it.
        sql = re.sub(
            r" (IN|VALUES)\s*"
            r"\((?!,)[^(),]*(?:\([^(),]*(?:\([^(),]*\)[^(),]*)*\)[^(),]*)*,[^)]+\)",
            " \\1 (XYZ)",
            sql,
            flags=re.IGNORECASE,
        )

        return sql.strip()
