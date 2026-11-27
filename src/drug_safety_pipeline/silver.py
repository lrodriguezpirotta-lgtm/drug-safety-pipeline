import json
import pandas as pd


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
    reportes_silver=df[COLUMNAS_REPORTES].copy() #crea un nuevo dataframe con las columnas en COLUMNAS_REPORTES.
    pacientes=df["patient"].apply(json.loads) #convierte la columna patient de string JSON a diccionario.
    reportes_silver["patient_sex"]=pacientes.apply(lambda x: x.get("patientsex", None)) #extrae el sexo del paciente del diccionario y lo agrega al nuevo dataframe.
    reportes_silver["patient_age"]=pacientes.apply(lambda x: x.get("patientonsetage", None)) #extrae la edad del paciente del diccionario y lo agrega al nuevo dataframe.
    reportes_silver["receivedate"]=pd.to_datetime(reportes_silver["receivedate"], format="%Y%m%d") #convierte la columna receivedate a formato datetime. No le pongo errors coerce porque si una fecha viniera mal esccrita quiero enterarme.
    reportes_silver["patient_age"]=pd.to_numeric(reportes_silver["patient_age"], errors="coerce") #convierte la columna patient_age a formato numérico. Si hay algún valor que no se pueda convertir, se reemplaza por NaN.
    return reportes_silver