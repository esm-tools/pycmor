"""data_specs_version comes from the CMIP7 CV, not from the Data Request version."""

import sys
import types
from types import SimpleNamespace

import pytest

from pycmor.std_lib import global_attributes as ga


@pytest.fixture
def cv(monkeypatch):
    """Stand in for esgvoc with the given registered values."""
    registered = []
    projects = types.ModuleType("esgvoc.api.projects")
    projects.get_all_terms_in_collection = lambda project, collection: [SimpleNamespace(drs_name=v) for v in registered]
    monkeypatch.setitem(sys.modules, "esgvoc.api.projects", projects)
    monkeypatch.setattr(ga, "_data_specs_version_cache", {})
    return registered


def attrs(**rule):
    return ga.CMIP7GlobalAttributes(SimpleNamespace(version="1.2.2.6"), {}, rule)


def test_the_registered_value_and_not_the_dreq_version(cv):
    cv.append("MIP-DS7.1.0.0")
    rule = {"CMIP7_DReq_metadata": "/x/v1.2.2.6/metadata.json"}
    assert attrs(**rule).get_data_specs_version() == "MIP-DS7.1.0.0"


def test_the_rule_can_set_it(cv):
    cv.append("MIP-DS7.1.0.0")
    assert attrs(data_specs_version="MIP-DS7.1.1.0").get_data_specs_version() == "MIP-DS7.1.1.0"


def test_several_registered_values_need_a_choice(cv):
    cv.extend(["MIP-DS7.1.0.0", "MIP-DS7.1.1.0"])
    with pytest.raises(ValueError, match="set data_specs_version"):
        attrs().get_data_specs_version()


def test_without_a_cv_it_falls_back(cv, monkeypatch):
    def broken(project, collection):
        raise RuntimeError("no database")

    monkeypatch.setattr(sys.modules["esgvoc.api.projects"], "get_all_terms_in_collection", broken)
    assert attrs().get_data_specs_version() == "MIP-DS7.1.0.0"
