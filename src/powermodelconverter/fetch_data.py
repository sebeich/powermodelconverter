"""Provide the third-party network data that is not shipped with the repository.

Downloaded files are fetched from their original publishers and checked against
a pinned SHA-256; generated files are built from an installed package. Both are
written to the git-ignored paths the tests, the validation report and the
experiments read. Sources and terms are listed in THIRD_PARTY_DATA.md.

    python scripts/fetch_test_data.py              # all datasets
    python scripts/fetch_test_data.py case9 smallgrid ieee_european_lv
    python scripts/fetch_test_data.py --check      # report what is missing, download nothing

The tests, the report generator and the experiment runner call ``ensure()``,
which provides only what is missing.

Downloads use only the Python standard library; the generated network needs
pandapower. Existing files with the expected checksum are left alone.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import io
import sys
import tempfile
import urllib.request
import zipfile
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
CGMES_DIR = REPO_ROOT / "validation_cases/native/cgmes"


@dataclass(frozen=True)
class Target:
    path: Path
    sha256: str | None  # None: generated, checked for presence only


@dataclass(frozen=True)
class Dataset:
    name: str
    description: str
    url: str | None  # None: generated locally
    sha256: str | None
    targets: tuple[Target, ...]


DATASETS = (
    Dataset(
        name="case9",
        description="MATPOWER 8.0 data/case9.m",
        url="https://raw.githubusercontent.com/MATPOWER/matpower/8.0/data/case9.m",
        sha256="ee50fc7bf9f6019c0f3a3bc94d20978cc667b08f695dc725d00dbd998b358623",
        targets=(Target(REPO_ROOT / "validation_cases/native/matpower/case9.m",
                        "ee50fc7bf9f6019c0f3a3bc94d20978cc667b08f695dc725d00dbd998b358623"),),
    ),
    Dataset(
        name="smallgrid",
        description="ENTSO-E CGMES conformity test configurations (CAS v2.0), SmallGrid bus-branch base case and boundary",
        url="https://www.entsoe.eu/Documents/CIM_documents/Grid_Model_CIM/TestConfigurations_packageCASv2.0.zip",
        sha256="c5832f9210d8a9a4ce0eccdd8c6dc524b206ab65ec70fe74c4afb76a5b53343a",
        targets=(
            Target(CGMES_DIR / "CGMES_v2.4.15_SmallGridTestConfiguration_BaseCase_Complete_v3.0.0.zip",
                   "015355b3dcb22eed26286679bf9094746817f6fa12e2a4d8e237a3fd812a43bb"),
            Target(CGMES_DIR / "CGMES_v2.4.15_SmallGridTestConfiguration_Boundary_v3.0.0.zip",
                   "130b098ea3c2d17675323ccdf70ea1bfab91ae5982de76b13458536abfd51938"),
        ),
    ),
    Dataset(
        name="ieee_european_lv",
        description="IEEE European LV test feeder as provided by pandapower.networks.ieee_european_lv_asymmetric()",
        url=None,
        sha256=None,
        targets=(Target(REPO_ROOT / "validation_cases/native/pandapower/ieee_european_lv_asymmetric.json", None),),
    ),
)
BY_NAME = {dataset.name: dataset for dataset in DATASETS}


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _present(dataset: Dataset) -> bool:
    for target in dataset.targets:
        if not target.path.exists():
            return False
        if target.sha256 is not None and _sha256(target.path.read_bytes()) != target.sha256:
            return False
    return True


def _download(dataset: Dataset) -> bytes:
    request = urllib.request.Request(dataset.url, headers={"User-Agent": "powermodelconverter-fetch"})
    with urllib.request.urlopen(request, timeout=300) as response:
        data = response.read()
    digest = _sha256(data)
    if digest != dataset.sha256:
        raise RuntimeError(f"{dataset.name}: checksum mismatch for {dataset.url} (got {digest}, expected {dataset.sha256})")
    return data


def _write_atomic(path: Path, data: bytes, expected: str) -> None:
    if _sha256(data) != expected:
        raise RuntimeError(f"checksum mismatch for {path.name}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        handle.write(data)
        tmp = Path(handle.name)
    tmp.chmod(0o644)  # NamedTemporaryFile creates 0600
    tmp.replace(path)


def _install(dataset: Dataset, data: bytes) -> None:
    if dataset.name == "case9":
        target = dataset.targets[0]
        _write_atomic(target.path, data, target.sha256)
    elif dataset.name == "smallgrid":
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            for target in dataset.targets:
                _write_atomic(target.path, archive.read(f"SmallGrid/BusBranch/{target.path.name}"), target.sha256)
    else:  # pragma: no cover - guarded by DATASETS
        raise ValueError(dataset.name)


def _generate(dataset: Dataset) -> None:
    if dataset.name == "ieee_european_lv":
        import pandapower as pp
        import pandapower.networks as pn

        target = dataset.targets[0].path
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=target.parent, suffix=".json", delete=False) as handle:
            tmp = Path(handle.name)
        pp.to_json(pn.ieee_european_lv_asymmetric(), str(tmp))
        tmp.chmod(0o644)  # NamedTemporaryFile creates 0600
        tmp.replace(target)
    else:  # pragma: no cover - guarded by DATASETS
        raise ValueError(dataset.name)


def fetch(names: list[str] | None = None, *, quiet: bool = False) -> list[str]:
    """Fetch the named datasets (all when ``names`` is empty); return the names downloaded."""
    downloaded = []
    for name in names or list(BY_NAME):
        dataset = BY_NAME[name]
        if _present(dataset):
            continue
        if not quiet:
            source = f"from {dataset.url}" if dataset.url else "generated locally"
            print(f"fetching {dataset.name}: {dataset.description}\n  {source}", file=sys.stderr)
        if dataset.url is None:
            _generate(dataset)
        else:
            _install(dataset, _download(dataset))
        downloaded.append(name)
    return downloaded


def missing(names: list[str] | None = None) -> list[str]:
    return [name for name in names or list(BY_NAME) if not _present(BY_NAME[name])]


def ensure() -> None:
    """Download whatever is missing; a no-op when every dataset is present."""
    if missing():
        fetch()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("datasets", nargs="*", choices=[[], *BY_NAME], metavar="dataset",
                        help=f"datasets to fetch (default: all of {', '.join(BY_NAME)})")
    parser.add_argument("--check", action="store_true", help="only report missing datasets")
    args = parser.parse_args(argv)
    if args.check:
        absent = missing(args.datasets)
        print("missing: " + ", ".join(absent) if absent else "all present")
        return 1 if absent else 0
    names = args.datasets or list(BY_NAME)
    if not args.datasets and importlib.util.find_spec("pandapower") is None:
        skipped = [name for name in names if BY_NAME[name].url is None]
        names = [name for name in names if name not in skipped]
        print(f"pandapower is not installed: skipping {', '.join(skipped)} "
              "(generated on first use by the tests, the report and the experiments)", file=sys.stderr)
    fetch(names)
    print("done")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
