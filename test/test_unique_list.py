import copy
import pickle

import pytest

from sql_metadata import Parser
from sql_metadata.utils import UniqueList


@pytest.mark.parametrize(
    "clone", [copy.copy, copy.deepcopy, lambda x: pickle.loads(pickle.dumps(x))]
)
def test_unique_list_clone_keeps_items(clone):
    """Copies and unpickled lists keep their items and stay unique."""
    original = Parser("SELECT a, b FROM t").columns
    cloned = clone(original)
    assert isinstance(cloned, UniqueList)
    assert cloned == ["a", "b"]
    cloned.append("a")
    cloned.append("c")
    assert cloned == ["a", "b", "c"]
    assert original == ["a", "b"]
