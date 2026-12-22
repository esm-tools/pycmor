"""activity_id for CMIP7 must be the upper-case DRS form, also when it comes from the CV."""

from pycmor.std_lib.global_attributes import CMIP7GlobalAttributes


def _ga(experiment_id, cv_experiments, activity_id="CMIP"):
    cv = {"experiment": cv_experiments}
    rule_dict = {"experiment_id": experiment_id, "activity_id": activity_id}
    return CMIP7GlobalAttributes(drv={}, cv=cv, rule_dict=rule_dict)


def test_activity_from_cv_is_upper_case():
    # The CMIP7 CV keys experiments by their lower-case id and stores the
    # activity as the bare id, so "historical" is found and gets "cmip".
    ga = _ga("historical", {"historical": {"activity": ["cmip"]}})
    assert ga.get_activity_id() == "CMIP"


def test_activity_fallback_from_rule_unchanged():
    # "piControl" is not a key of the CV ("picontrol" is), so the rule value is used.
    ga = _ga("piControl", {"picontrol": {"activity": ["cmip"]}})
    assert ga.get_activity_id() == "CMIP"


def test_activity_takes_the_registry_drs_name(monkeypatch):
    # Upper-casing "scenariomip" gave "SCENARIOMIP" in esm-scen7-h, which the
    # cmip7 DRS validator rejects at the activity position.
    from types import SimpleNamespace

    import esgvoc.api.projects as projects

    terms = [SimpleNamespace(id="cmip", drs_name="CMIP"), SimpleNamespace(id="scenariomip", drs_name="ScenarioMIP")]
    monkeypatch.setattr(projects, "get_all_terms_in_collection", lambda project, collection: terms)
    ga = _ga("esm-scen7-h", {"esm-scen7-h": {"activity": ["scenariomip"]}}, activity_id=None)
    assert ga.get_activity_id() == "ScenarioMIP"
