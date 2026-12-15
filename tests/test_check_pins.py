import importlib.util
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check_pins.py"
spec = importlib.util.spec_from_file_location("check_pins", SCRIPT)
check_pins = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check_pins)


def _write(root: Path, *, airflow_tzdata: str, spark: str) -> None:
    (root / "pyproject.toml").write_text(
        '[project]\ndependencies = ["tzdata==2026.6", "requests>=2.34.2"]\n'
        '[project.optional-dependencies]\ndev = ["pyspark==3.5.10"]\n'
    )
    (root / "airflow").mkdir()
    (root / "airflow" / "requirements.txt").write_text(
        f"# comment\ntzdata=={airflow_tzdata}\nRequests >= 2.34.2\n"
    )
    (root / "spark").mkdir()
    (root / "spark" / "Dockerfile").write_text(f"ARG SPARK_VERSION={spark}\n")


def test_the_repository_pins_match():
    assert check_pins.mismatches(check_pins.collect()) == []


def test_matching_pins_pass(tmp_path):
    _write(tmp_path, airflow_tzdata="2026.6", spark="3.5.10")
    assert check_pins.mismatches(check_pins.collect(tmp_path)) == []


def test_every_mismatch_is_reported(tmp_path):
    _write(tmp_path, airflow_tzdata="2025.2", spark="3.5.8")
    assert check_pins.mismatches(check_pins.collect(tmp_path)) == [
        "pyspark: pyproject.toml ==3.5.10, spark/Dockerfile ==3.5.8",
        "tzdata: airflow/requirements.txt ==2025.2, pyproject.toml ==2026.6",
    ]
