"""Lookback: cuando la FDA actualiza la base, reprocesa el último trimestre publicado y el anterior."""
import duckdb
import pandas as pd

from drug_safety_pipeline import bronze, silver
from drug_safety_pipeline.extract import (
    fecha_de_ultima_actualizacion_de_FDA,
    ultimo_registro_publicado,
)

BASE = "data/warehouse.duckdb"


def ventana_lookback(ultima_publicada):
    """Devuelve las fechas a reprocesar, en formato AAAAMMDD.

    Son el trimestre de la última fecha publicada y el trimestre anterior.
    """
    fin = pd.to_datetime(ultima_publicada, format="%Y%m%d")
    inicio = (fin.to_period("Q") - 1).start_time
    return [dia.strftime("%Y%m%d") for dia in pd.date_range(inicio, fin)]


def leer_actualizacion_guardada():
    """Devuelve la última fecha de actualización guardada, o None si es la primera vez."""
    con = duckdb.connect(BASE)
    con.execute("CREATE TABLE IF NOT EXISTS control_actualizaciones (fecha VARCHAR)")
    fila = con.execute("SELECT fecha FROM control_actualizaciones").fetchone()
    con.close()
    return fila[0] if fila else None


def guardar_actualizacion(fecha):
    """Guarda la fecha de actualización, reemplazando la anterior."""
    con = duckdb.connect(BASE)
    con.execute("CREATE TABLE IF NOT EXISTS control_actualizaciones (fecha VARCHAR)")
    con.execute("DELETE FROM control_actualizaciones")
    con.execute("INSERT INTO control_actualizaciones VALUES (?)", [fecha])
    con.close()


def main():
    """Si la FDA actualizó la base, reprocesa el último trimestre publicado y el anterior."""
    actual = fecha_de_ultima_actualizacion_de_FDA()
    guardada = leer_actualizacion_guardada()

    if guardada is None:
        guardar_actualizacion(actual)
        print(f"Primera vez: guardo la fecha de actualización {actual}, sin reprocesar.")
        return

    if actual == guardada:
        print(f"Sin novedades: la base sigue actualizada al {actual}.")
        return

    fechas = ventana_lookback(ultimo_registro_publicado())
    print(f"La FDA actualizó la base: {guardada} → {actual}. Reproceso {len(fechas)} días.")
    for fecha in fechas:
        bronze.main(fecha)
        silver.main(fecha)
    guardar_actualizacion(actual)