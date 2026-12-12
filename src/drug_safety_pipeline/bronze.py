"""Capa bronze que trae lo datos crudos de la API y los guarda en un archivo Parquet. La única transformación que hace es convertir las columnas anidadas en strings JSON para poder guardarlas en Parquet."""
import json
from datetime import UTC, datetime

import pandas as pd

from drug_safety_pipeline.extract import paginar, ultimo_registro_publicado

DIRECTORIO = "data/bronze" #acá pongo el archivo Parquet
COLUMNAS = ["reportduplicate", "primarysource", "sender", "receiver", "patient"] #son las columnas de la API que están anidadas.
MAX_DIAS_SIN_DATOS=150 #Es el valor x default; en Airflow se toma de la Variable max_dias_sin_datos. Se usa para que si la API no tiene datos de un día, no se rompa el proceso. Si la fecha que se intenta procesar es mayor a 150 días de la última fecha publicada, se interrumpe el proceso.

def build_bronze(datos, ingestion_ts):
    """Función que recibe los datos de la API y convierte cada columna anidada en un string JSON para poder guardarla en Parquet."""
    df=pd.DataFrame(datos["results"]) #acá nace el dataframe con las columnas que devuelve la API, incluyendo las 5 anidadas.
    for columna in COLUMNAS: #son columnas que ya existen. Las recorre y cambia el contenido a texto.
        if columna not in df.columns: #hay reportes que no traen la columna de report duplicates lo vimos probando
             df[columna] = None
        df[columna]=df[columna].apply(json.dumps)
    df["ingestion_ts"]=ingestion_ts #agregamos una columna con la fecha de ingestión, es decir, el momento en el que se bajó un dato.
    return df

def guardar_bronze(df, fecha):
    """Función que guarda el DataFrame en un archivo Parquet."""
    df.to_parquet(f"{DIRECTORIO}/bronze_{fecha}.parquet") #guardar el archivo con la fecha procesada hace que correrlo dos veces no duplique
    
def main(fecha, max_dias_sin_datos=MAX_DIAS_SIN_DATOS):
    """Función principal que extrae los datos de la API, construye el DataFrame y lo guarda en un archivo Parquet. Procesa un día de punta a punta."""
    datos= paginar(fecha)
    if not datos["results"]:
        ultima_fecha_publicada=datetime.strptime(ultimo_registro_publicado(), "%Y%m%d")
        fecha_formatodt=datetime.strptime(fecha, "%Y%m%d")
        if fecha_formatodt <= ultima_fecha_publicada:
            raise ValueError(f"Se intentó procesar la fecha {fecha}, pero no hay reportes. La última fecha publicada es {ultima_fecha_publicada.strftime('%Y%m%d')}, así que ese día ya debería tener datos.")
        if (fecha_formatodt-ultima_fecha_publicada).days>max_dias_sin_datos:
            raise ValueError(f"Se intentó procesar la fecha {fecha}, pero no hay reportes publicados para esa fecha. La última fecha publicada es {ultima_fecha_publicada.strftime('%Y%m%d')}. Se permite procesar hasta {max_dias_sin_datos} días sin datos, por lo que se interrumpe el proceso.")
        print(f"No hay reportes para la fecha {fecha}")
        return
    df=build_bronze(datos, datetime.now(UTC))
    guardar_bronze(df, fecha) #la fecha es el día que se procesa, en formato AAAAMMDD y se usa para pedirle los reportes a la API y para nombrar el archivo.
