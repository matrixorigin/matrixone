"""The query builder must not mutate reusable fulltext groups."""
import pytest

from matrixone.sqlalchemy_ext.fulltext_search import FulltextQueryBuilder, group


def test_reusing_group_in_a_second_query_does_not_change_first():
    terms = group().medium("java", "kotlin")
    first = FulltextQueryBuilder().must(terms)
    second = FulltextQueryBuilder().must_not(terms)
    assert first.build() == "+(java kotlin)"
    assert second.build() == "-(java kotlin)"
    assert terms.group_type == "or"
    assert not terms.is_tilde


@pytest.mark.parametrize("method,expected", [
    ("must", "+(java kotlin)"),
    ("must_not", "-(java kotlin)"),
    ("encourage", "(java kotlin)"),
    ("discourage", "~(java kotlin)"),
])
def test_each_group_operator_keeps_caller_group_unchanged(method, expected):
    terms = group().medium("java", "kotlin")
    assert getattr(FulltextQueryBuilder(), method)(terms).build() == expected
    assert terms.group_type == "or"
    assert not terms.is_tilde


@pytest.mark.parametrize("method,expected", [
    ("must", "+(java kotlin)"),
    ("must_not", "-(java kotlin)"),
    ("encourage", "(java kotlin)"),
])
def test_reusing_discouraged_group_uses_new_operator(method, expected):
    terms = group().medium("java", "kotlin")
    previous = FulltextQueryBuilder().discourage(terms)
    assert getattr(FulltextQueryBuilder(), method)(terms).build() == expected
    assert previous.build() == "~(java kotlin)"


def test_mutating_source_group_after_attachment_does_not_change_query():
    terms = group().medium("java")
    query = FulltextQueryBuilder().must(terms)
    terms.medium("kotlin")
    assert query.build() == "+(java)"


def test_nested_group_snapshot_is_independent():
    inner = group().medium("java")
    outer = group().medium("language").add_group(inner)
    query = FulltextQueryBuilder().must(outer)
    before = query.build()
    inner.medium("kotlin")
    assert query.build() == before


def test_plain_terms_preserve_existing_semantics():
    query = FulltextQueryBuilder().must("java").must_not("spam").encourage("guide").discourage("old")
    assert query.build() == "+java -spam guide ~old"
