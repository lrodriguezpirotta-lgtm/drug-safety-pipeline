from drug_safety_pipeline import lookback


def test_ventana_trimestreactual_y_anterior():
    fechas = lookback.ventana_lookback("20260930")
    assert fechas[0] == "20260401"
    assert fechas[-1] == "20260930"


def test_guarda_sin_reprocesar(monkeypatch):
    """Función que guarda sin reprocesar porque nunca vio los datos"""
    guardadas = []
    reprocesadas = []
    monkeypatch.setattr(lookback, "fecha_de_ultima_actualizacion_de_FDA", lambda: "2026-10-28")
    monkeypatch.setattr(lookback, "leer_actualizacion_guardada", lambda: None)
    monkeypatch.setattr(lookback, "guardar_actualizacion", guardadas.append)
    monkeypatch.setattr(lookback.bronze, "main", reprocesadas.append)
    lookback.main()
    assert guardadas == ["2026-10-28"]
    assert reprocesadas == []


def test_no_reprocesa(monkeypatch):
    reprocesadas = []
    monkeypatch.setattr(lookback, "fecha_de_ultima_actualizacion_de_FDA", lambda: "2026-10-28")
    monkeypatch.setattr(lookback, "leer_actualizacion_guardada", lambda: "2026-10-28")
    monkeypatch.setattr(lookback.bronze, "main", reprocesadas.append)
    lookback.main()
    assert reprocesadas == []


def test_actualizacion_nueva_reprocesa_la_ventana(monkeypatch):
    guardadas = []
    reprocesadas = []
    monkeypatch.setattr(lookback, "fecha_de_ultima_actualizacion_de_FDA", lambda: "2027-01-27")
    monkeypatch.setattr(lookback, "leer_actualizacion_guardada", lambda: "2026-10-28")
    monkeypatch.setattr(lookback, "ultimo_registro_publicado", lambda: "20261231")
    monkeypatch.setattr(lookback, "guardar_actualizacion", guardadas.append)
    monkeypatch.setattr(lookback.bronze, "main", reprocesadas.append)
    monkeypatch.setattr(lookback.silver, "main", lambda fecha: None)
    lookback.main()
    assert reprocesadas[0] == "20260701"
    assert reprocesadas[-1] == "20261231"
    assert guardadas == ["2027-01-27"]