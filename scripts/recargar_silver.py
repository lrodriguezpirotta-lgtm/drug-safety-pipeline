"""Reconstruye silver desde bronze, sin llamar a la API.

Usar cuando cambia la estructura de alguna tabla de silver.
Borra la tabla de reportes y la vuelve a cargar con todos los días de bronze.
"""
import os

import duckdb

from drug_safety_pipeline import gold, silver

con = duckdb.connect("data/warehouse.duckdb")
con.execute("DROP TABLE reportes")
con.close()

for archivo in sorted(os.listdir("data/bronze")):
    fecha = archivo.replace("bronze_", "").replace(".parquet", "")
    silver.main(fecha)
    print("listo", fecha)

gold.main()