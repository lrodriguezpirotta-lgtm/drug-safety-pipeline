import json

import pandas as pd

from drug_safety_pipeline.silver import separar_cuarentena

PACIENTE_OK = json.dumps({"drug": [{"medicinalproduct": "A"}], "reaction": [{"reactionmeddrapt": "B"}]})
PACIENTE_SIN_REACCION = json.dumps({"drug": [{"medicinalproduct": "A"}]})

DF_PRUEBA = pd.DataFrame({
    "safetyreportid": ["1", "2", None, "4", "4"],
    "patient": [PACIENTE_OK, PACIENTE_SIN_REACCION, PACIENTE_OK, PACIENTE_OK, PACIENTE_OK],
})


def test_separa_validos_y_cuarentena():
    validos, cuarentena = separar_cuarentena(DF_PRUEBA)
    assert list(validos["safetyreportid"]) == ["1"]
    assert len(cuarentena) == 4


def test_motivos_de_cuarentena():
    _, cuarentena = separar_cuarentena(DF_PRUEBA)
    motivos = list(cuarentena["motivo"])
    assert motivos.count("sin medicamento o reacción") == 1
    assert motivos.count("sin id") == 1
    assert motivos.count("id duplicado") == 2