import pytest

from drug_safety_pipeline import bronze


def sin_reportes(fecha):
    return {"results": []}


def ultima_publicada_30_sep():
    return "20260930"


def test_dia_publicado_sin_datos_falla(monkeypatch):
    monkeypatch.setattr(bronze, "paginar", sin_reportes)
    monkeypatch.setattr(bronze, "ultimo_registro_publicado", ultima_publicada_30_sep)
    with pytest.raises(ValueError):
        bronze.main("20260815")


def test_dia_reciente_sin_datos_no_falla(monkeypatch):
    monkeypatch.setattr(bronze, "paginar", sin_reportes)
    monkeypatch.setattr(bronze, "ultimo_registro_publicado", ultima_publicada_30_sep)
    bronze.main("20261015")


def test_mucho_tiempo_sin_datos_falla(monkeypatch):
    monkeypatch.setattr(bronze, "paginar", sin_reportes)
    monkeypatch.setattr(bronze, "ultimo_registro_publicado", ultima_publicada_30_sep)
    with pytest.raises(ValueError):
        bronze.main("20270601")