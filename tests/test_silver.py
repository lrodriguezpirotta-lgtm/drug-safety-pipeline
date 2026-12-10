import json

import pandas as pd

from drug_safety_pipeline.silver import build_reacciones_silver

PACIENTE = {
    "reaction": [
        {"reactionmeddrapt": "NAUSEA", "reactionoutcome": "1"},
        {"reactionmeddrapt": "MAREO", "reactionoutcome": "1"},
    ]
}

DF_PRUEBA = pd.DataFrame({
    "safetyreportid": ["1"],
    "receivedate": ["20260901"],
    "ingestion_ts": [pd.Timestamp("2026-01-01")],
    "patient": [json.dumps(PACIENTE)],
})

def test_separacion_por_reacciones_silver():
    df=build_reacciones_silver(DF_PRUEBA)
    assert len(df)==2
    assert list(df["reactionmeddrapt"]) == ["NAUSEA", "MAREO"]
    assert list(df["safetyreportid"]) == ["1", "1"]