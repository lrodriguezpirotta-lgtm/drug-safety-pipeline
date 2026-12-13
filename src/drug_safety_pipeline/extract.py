"""Archivo que interactúa con la API de la FDA para traer los reportes de eventos adversos recibidos en un día."""
import os

import requests
from dotenv import load_dotenv

load_dotenv()

URL = "https://api.fda.gov/drug/event.json"
API_KEY = os.getenv("OPENFDA_API_KEY")
MAX_REGISTROS_POR_LLAMADA=1000

def pedir_pagina(fecha, skip=0):
    """Trae una tanda de hasta 1000 reportes de eventos adversos recibidos en un día.
    
    OpenFDA limita a como máximo 1000 reportes por llamada, asi que parqa pedir un día completo usamos la función paginar que llama a esta función varias veces hasta traer todos los reportes del día.
    Devuelve None si no hay reportes para ese día. Solo se considera "sin datos" el 404 con NOT_FOUND, y cualquier otro error sigue fallando.
    La fecha va en formato AAAAMMDD, por ejemplo "20260901".
    """
    filtros = {
        "search": f"receivedate:[{fecha} TO {fecha}]",
        "limit": MAX_REGISTROS_POR_LLAMADA,
        "skip": skip,
        "api_key": API_KEY
    }
    #El TO es la sintaxis que usa la API de la FDA para indicar un rango de fechas.
    respuesta = requests.get(URL, params=filtros, timeout=10)
    if respuesta.status_code == 404 and respuesta.json().get("error", {}).get("code") == "NOT_FOUND":
        return None
    respuesta.raise_for_status()
    return respuesta.json()

def paginar(fecha):
    """Trae todos los reportes de eventos adversos recibidos en un día.
    
    La fecha va en formato AAAAMMDD, por ejemplo "20260901".
    """
    skip = 0
    results=[]
    while True:
        pagina = pedir_pagina(fecha, skip)
        if pagina is None:
            break
        results.extend(pagina["results"])
        skip += MAX_REGISTROS_POR_LLAMADA
        if len(pagina["results"]) < MAX_REGISTROS_POR_LLAMADA:
            break
    return {"results": results}

def ultimo_registro_publicado():
    """Devuelve la fecha del último registro publicado en la API de la FDA, en formato AAAAMMDD, por ejemplo "20260901"."""
    sort = {"sort": "receivedate:desc"}
    filtros = {"limit": 1, **sort, "api_key": API_KEY}
    respuesta = requests.get(URL, params=filtros, timeout=10)
    respuesta.raise_for_status()
    return respuesta.json()["results"][0]["receivedate"]

def fecha_de_ultima_actualizacion_de_FDA():
    """Devuelve la fecha de la última actualización de la API."""
    filtros = {"limit": 1, "api_key": API_KEY}
    respuesta = requests.get(URL, params=filtros, timeout=10)
    respuesta.raise_for_status()
    return respuesta.json()["meta"]["last_updated"]
    