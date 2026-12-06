"""Offline contract for ``driver_parameters`` across SQLAlchemy versions.

SQLAlchemy decides between ``execute`` and ``executemany`` from the *shape* of
the parameter payload, which makes a tuple of collections ambiguous. The SDK
resolves that ambiguity explicitly: a tuple is always one parameter collection,
a list is always a sequence of collections. These assertions pin that contract
so a SQLAlchemy upgrade cannot silently change execution mode.
"""

from __future__ import annotations

import pytest

from matrixone._driver_execution import driver_parameters


@pytest.mark.parametrize(
    "params, expected",
    [
        # A tuple is one positional collection, including collection-valued bindings.
        ((1,), [(1,)]),
        ((1, "a"), [(1, "a")]),
        ((None, 2), [(None, 2)]),
        (([1, 2, 3],), [([1, 2, 3],)]),
        (((1, 2), (3, 4)), [((1, 2), (3, 4))]),
        (((1,), (2,)), [((1,), (2,))]),
        ((), [()]),
        # A list keeps SQLAlchemy's executemany form unchanged.
        ([], []),
        ([(1,), (2,)], [(1,), (2,)]),
        ([[1], [2]], [[1], [2]]),
        # Named binding is passed through untouched.
        ({"a": 1}, {"a": 1}),
        ({}, {}),
        # No parameters means no wrapping.
        (None, None),
    ],
)
def test_driver_parameters_keeps_one_collection_per_tuple(params, expected) -> None:
    assert driver_parameters(params) == expected


def test_driver_parameters_preserves_identity_for_passthrough_shapes() -> None:
    """Lists and dicts must reach the driver unwrapped, without copying."""
    many = [(1,), (2,)]
    named = {"a": 1}
    assert driver_parameters(many) is many
    assert driver_parameters(named) is named


def test_driver_parameters_does_not_inspect_element_types() -> None:
    """A collection-valued first binding is data, never a mode switch."""
    wrapped = driver_parameters(([1, 2],))
    assert wrapped == [([1, 2],)]
    assert isinstance(wrapped, list) and len(wrapped) == 1
