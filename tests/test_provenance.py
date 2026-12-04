from powermodelconverter.provenance import JULIA_PROJECTS, julia_manifest_versions, provenance


def test_julia_manifests_pin_the_expected_versions():
    pm = julia_manifest_versions(JULIA_PROJECTS["julia_pm"])
    pmd = julia_manifest_versions(JULIA_PROJECTS["julia_pmd"])
    assert pm["julia_version"] == "1.12.3"
    assert pm["PowerModels"] == "0.21.5"
    assert pmd["PowerModelsDistribution"] == "0.16.0"
    assert pm["Ipopt"] == pmd["Ipopt"] == "1.14.1"


def test_provenance_has_required_fields():
    block = provenance()
    for key in ("pmc_git", "image_id", "python", "julia", "opendss_engine"):
        assert key in block
    assert block["python"]["pandapower"]
