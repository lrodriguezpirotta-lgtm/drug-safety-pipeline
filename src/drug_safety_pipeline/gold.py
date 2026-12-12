"""Archivo que crea tres tablas , a partir de la capa silver en la base de datos DuckDB."""
import duckdb

BASE = "data/warehouse.duckdb"
REPORTES_POR_DIA="""
CREATE OR REPLACE VIEW gold_reportes_por_dia AS
SELECT
    receivedate,
    COUNT(*) AS total_reportes,
    COUNT(*) FILTER (WHERE serious = '1') AS casos_graves
FROM reportes
GROUP BY receivedate
"""

SUSTANCIAS_MAS_REPORTADAS="""
CREATE OR REPLACE VIEW gold_sustancias_mas_reportadas AS
SELECT
    activesubstancename,
    COUNT(DISTINCT safetyreportid) AS sustancias_reportadas
FROM medicamentos
WHERE activesubstancename IS NOT NULL
GROUP BY activesubstancename
"""

REACCIONES_MAS_REPORTADAS="""
CREATE OR REPLACE VIEW gold_reacciones_mas_reportadas AS
SELECT
    reactionmeddrapt,
    COUNT(DISTINCT safetyreportid) AS reacciones_reportadas
FROM reacciones
WHERE reactionmeddrapt IS NOT NULL
GROUP BY reactionmeddrapt
"""

def main():
    """Función principal que crea la vista gold_reportes_por_dia en la base de datos DuckDB, que contiene el número total de reportes y el número de casos graves por día."""
    con = duckdb.connect(BASE)
    con.execute(REPORTES_POR_DIA)
    con.execute(SUSTANCIAS_MAS_REPORTADAS)
    con.execute(REACCIONES_MAS_REPORTADAS)
    con.close()