from pathlib import Path

import pytest


@pytest.mark.description("The Tracker server image includes its Python health probe.")
def test_server_image_includes_health_probe() -> None:
    dockerfile = (Path(__file__).parents[2] / "Dockerfile").read_text()
    assert "COPY services/tracker/health_probe.py /app/health_probe.py" in dockerfile
