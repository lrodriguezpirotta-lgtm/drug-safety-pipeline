import json
import os

import duckdb
import pandas as pd

BASE = "data/warehouse.duckdb"

COLUMNAS_REPORTES = [
    "safetyreportid",
    "safetyreportversion",
    "receivedate",
    "primarysourcecountry",
    "occurcountry",
    "serious",
    "seriousnessdeath",
    "seriousnesshospitalization",
    "seriousnesslifethreatening",
    "seriousnessdisabling",
    "reporttype",
    "companynumb",
    "ingestion_ts",
]

def build_reportes_silver(df):
    """Función que recibe un DataFrame de la capa Bronze y lo transforma en un DataFrame de la capa Silver, extrayendo los reportes de eventos adversos"""
    for columna in COLUMNAS_REPORTES:
        if columna not in df.columns:
            df[columna] = None
    reportes_silver=df[COLUMNAS_REPORTES].copy() #crea un nuevo dataframe con las columnas en COLUMNAS_REPORTES.
    pacientes=df["patient"].apply(json.loads) #convierte la columna patient de string JSON a diccionario.
    reportes_silver["patient_sex"]=pacientes.apply(lambda x: x.get("patientsex", None)) #extrae el sexo del paciente del diccionario y lo agrega al nuevo dataframe.
    reportes_silver["patient_age"]=pacientes.apply(lambda x: x.get("patientonsetage", None)) #extrae la edad del paciente del diccionario y lo agrega al nuevo dataframe.
    reportes_silver["receivedate"]=pd.to_datetime(reportes_silver["receivedate"], format="%Y%m%d") #convierte la columna receivedate a formato datetime. No le pongo errors coerce porque si una fecha viniera mal esccrita quiero enterarme.
    reportes_silver["patient_age"]=pd.to_numeric(reportes_silver["patient_age"], errors="coerce") #convierte la columna patient_age a formato numérico. Si hay algún valor que no se pueda convertir, se reemplaza por NaN.
    return reportes_silver

CAMPOS_MEDICAMENTOS = [
    "medicinalproduct",
    "drugcharacterization",
    "drugindication",
    "actiondrug",
    "drugdosagetext",
    "drugadministrationroute",
]
def build_medicamentos_silver(df):
    """Función que recibe un DataFrame de la capa Bronze y lo transforma en un DataFrame de la capa Silver, extrayendo los medicamentos de los reportes de eventos adversos"""
    medicamentos_silver=df[["safetyreportid", "ingestion_ts", "receivedate"]].copy()  #crea un nuevo dataframe con las columnas safetyreportid e ingestion_ts.
    pacientes=df["patient"].apply(json.loads) #convierte la columna patient de string JSON a diccionario.
    medicamentos_silver["patient_drug"]=pacientes.apply(lambda x: x.get("drug", [])) #extrae la lista de medicamentos del paciente del diccionario y lo agrega al nuevo dataframe.
    medicamentos_silver["receivedate"]=pd.to_datetime(medicamentos_silver["receivedate"], format="%Y%m%d") #convierte la columna receivedate a formato datetime. No le pongo errors coerce porque si una fecha viniera mal esccrita quiero enterarme.
    medicamentos_silver = medicamentos_silver.explode("patient_drug") #convierte una fila con lista en varias filas distintas, y borra las filas donde patient_drug quedo vacío.
    medicamentos_silver = medicamentos_silver[medicamentos_silver["patient_drug"].notna()]
    for campo in CAMPOS_MEDICAMENTOS:
        medicamentos_silver[campo] = medicamentos_silver["patient_drug"].apply(
            lambda x, campo=campo: x.get(campo)
        )#crea una columna para cada campo de la lista

    medicamentos_silver["activesubstancename"] = medicamentos_silver["patient_drug"].apply(
        lambda x: x.get("activesubstance", {}).get("activesubstancename")
    )

    medicamentos_silver = medicamentos_silver.drop(columns=["patient_drug"]) #borramos la columna patient_drug que ya no necesitamos, ya extrajimos todo.
    return medicamentos_silver

CAMPOS_REACCIONES = [
    "reactionmeddrapt",
    "reactionoutcome",
    "reactionmeddraversionpt",
]
def build_reacciones_silver(df):
    """Función que recibe un DataFrame de la capa Bronze y lo transforma en un DataFrame de la capa Silver, extrayendo las reacciones adversas de los reportes de eventos adversos"""
    reacciones_silver=df[["safetyreportid", "ingestion_ts", "receivedate"]].copy() 
    pacientes = df["patient"].apply(json.loads)
    reacciones_silver["patient_reaction"] = pacientes.apply(lambda x: x.get("reaction", []))
    reacciones_silver = reacciones_silver.explode("patient_reaction")
    reacciones_silver = reacciones_silver[reacciones_silver["patient_reaction"].notna()]
    reacciones_silver["receivedate"]=pd.to_datetime(reacciones_silver["receivedate"], format="%Y%m%d") #convierte la columna receivedate a formato datetime. No le pongo errors coerce porque si una fecha viniera mal esccrita quiero enterarme.
    for campo in CAMPOS_REACCIONES:
        reacciones_silver[campo] = reacciones_silver["patient_reaction"].apply(
            lambda x, campo=campo: x.get(campo)
        )

    reacciones_silver = reacciones_silver.drop(columns=["patient_reaction"])
    return reacciones_silver

def guardar_silver(df, tabla, fecha):
    """Función que guarda un DataFrame en la base de datos DuckDB"""
    receivedate = pd.to_datetime(fecha, format="%Y%m%d")
    con = duckdb.connect(BASE)
    con.execute(f"CREATE TABLE IF NOT EXISTS {tabla} AS SELECT * FROM df LIMIT 0" )
    con.execute(f"DELETE FROM {tabla} WHERE receivedate = ?", [receivedate]) #nos quedamos con una versión. la última
    con.execute(f"INSERT INTO {tabla} SELECT * FROM df")
    con.close()

def leer_bronze_parquet(fecha):
    """Función que lee un archivo parquet de la capa Bronze y lo devuelve como un DataFrame"""
    df_bronze = pd.read_parquet(f"data/bronze/bronze_{fecha}.parquet")
    return df_bronze

def main(fecha):
    """Función principal que recibe una fecha, lee el archivo parquet de la capa Bronze y lo transforma en las tres tablas de la capa Silver"""
    if f"bronze_{fecha}.parquet" not in os.listdir("data/bronze"):
        print(f"No existe el archivo bronze_{fecha}.parquet en data/bronze")
        return
    df=leer_bronze_parquet(fecha)
    reportes = build_reportes_silver(df)
    medicamentos = build_medicamentos_silver(df)
    reacciones = build_reacciones_silver(df)
    guardar_silver(reportes, "reportes", fecha)
    guardar_silver(medicamentos, "medicamentos", fecha)
    guardar_silver(reacciones, "reacciones", fecha)
    