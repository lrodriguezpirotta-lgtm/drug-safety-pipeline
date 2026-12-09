LISTA DE DECISIONES
- Por qué openFDA. Es una API temporal con volumen.  Características clave: granularidad diaria (si filtramos por receivedate cada día devuelve distinto), profundidad desde el 24/12/1986, unos 4.760 reportes por día, y 21 millones en total. Sin API key.

- El DAG recorre historia: La fuente publica trimestralmente y con atraso. Si corremos last_updated del 28/10 vemos datos hasta el 30/09. Ese atraso varía entre uno y cuatro meses según el momento del trimestre, así que pedir "lo de hace 45 días" funcionaría hoy y vendría vacío en diciembre. Por eso el DAG arranca en el pasado y procesa un día por corrida: siempre pide fechas que ya tienen datos publicados.

- Decidí hacer 3 tablas. Cada reporte trae listas anidadas de medicamentos y reacciones. Cruzarlas en una sola tabla multiplicaría las filas y armaría relaciones que no existen: un reporte con 5 reacciones y 2 medicamentos daría 10 filas, y contar filas ya no sería contar reportes. Sabemos que un paciente consumía a, b y c, y que los efectos adversos que tuvo fueron 1 y 2, pero no hay forma de asegurar qué medicamento causó qué reacción, si fue la combinación de los 3 o de solo 2.
Por eso es mejor hacer 3 tablas, una para reportes, una para medicamentos y otra para reacciones, unidas por el safetyreportid. En la de medicamentos vemos cuáles aparecen más seguido, con qué dosis e indicación, y si quien reportó los marcó como sospechosos. En la de reacciones vemos las más frecuentes y cómo terminaron. En la de reportes está el caso en sí: la fecha, el país, si fue grave y de qué tipo, quién lo reportó y la edad y el sexo del paciente. Esa es la tabla que da el denominador, porque cuenta casos únicos mientras las otras dos se multiplican.
Uniendo las tres tablas por el safetyreportid podemos ver qué medicamentos están presentes en los reportes de una reacción determinada, y con qué características del paciente, pero eso es co-ocurrencia: aparecen juntos en el mismo caso, no que uno causó al otro.

- Los reportes tienen esquemas variables; uno trae patientsex, otro no; uno trae el bloque openfda, otro no; y la inferencia de tipos anidados en Parquet es frágil con eso. Serializar a texto conserva el original tal cual, sin que ningún motor interprete nada. Bronze prioriza fidelidad; el aplanado se hace en silver.

- Nombramos al archivo con la fecha procesada para lograr la idempotencia. Si corremos 2 veces el mismo día se pisa el mismo archivo en lugar de crear uno nuevo.
QUÉ PASA SI HAY CAMBIOS ENTRE VERSIONES???
**Historial de versiones de reportes. Bronze guarda el último estado publicado de cada día: si un reporte vuelve corregido en una publicación posterior, el archivo se sobreescribe y la versión anterior se pierde. La fuente da las herramientas para conservarlo (safetyreportversion indica la versión y ingestion_ts cuándo se bajó), y se podría implementar leyendo el archivo existente antes de escribir y agregando solo los reportes con versión nueva. No se implementó porque no es verificable hasta que la FDA publique el próximo trimestre, y porque bronze se mantuvo simple y fiel a la fuente.**

- Por qué las columnas anidadas están declaradas explicitamente?Si se detectaran en cada corrida, el esquema de los Parquet podría cambiar según el día: una columna que viene vacía en todas las filas de una fecha no se detectaría como anidada, y al día siguiente sí.
Con la lista fija, si openFDA cambia su estructura el pipeline corta y queda visible en los logs de Airflow, en vez de seguir corriendo y guardar datos incompletos sin que nadie se entere. Preferimos una corrida fallada que se arregla, a datos mal cargados que se descubren meses después.

-CI con GitHub Actions. El archivo .github/workflows/ci.yml configura la integración continua. En cada push y en cada pull request a main, GitHub levanta una máquina virtual limpia con Ubuntu, baja el repositorio, instala uv, instala las dependencias con uv sync --locked usando las versiones exactas del uv.lock, y corre los tests con pytest.
Sirve para verificar que el proyecto funcione desde cero en una máquina que no es la mía: si dependiera de algo instalado localmente y no declarado en el pyproject.toml, la CI fallaría. También impide mergear un PR que rompa los tests.

- uv build produce 2 archivos. .whl y .tar.gz. Wheel es el paquete ya listo para instalar. Viene preparado: pip lo descomprime y lo pone en su lugar. tar.gz es el código fuente comprimido. Para instalarlo hay que construirlo primero. Por qué se generan los dos: el wheel sirve para la mayoría de los casos y es el que se instala normalmente. El tar.gz es el respaldo, para plataformas donde el wheel no sirva o para que alguien pueda inspeccionar y modificar el código.

- Bronze guarda el último estado publicado. Cada fecha procesada se escribe en su propio archivo Parquet, nombrado por esa fecha. Si se vuelve a procesar la misma fecha, el archivo se sobreescribe: me quedo con la última versión de cada reporte y pierdo la anterior.
Lo ideal sería que bronze acumulara, guardando todas las versiones de cada reporte para que silver decida cuál usar o arme el historial. No se implementó porque la fuente publica trimestralmente: para ver dos versiones distintas del mismo reporte haría falta procesar una fecha, esperar a la próxima publicación (enero) y volver a procesarla. Dentro del plazo del TP no se puede verificar que funcione.
Queda identificado como mejora pendiente.

CAPA SILVER:
Una fila por reporte, que es un caso: una persona a la que le pasó algo tomando uno o más medicamentos.
Lleva las columnas que en bronze ya estaban planas: el id y la versión del reporte, la fecha de recepción, el país de origen y el de ocurrencia, si fue grave y de qué tipo (muerte, hospitalización, amenaza de vida, discapacidad), el tipo de reporte, el laboratorio que lo envió y la fecha de ingesta.
Además se agregan el sexo y la edad del paciente. Esos no estaban como columnas: viven adentro del bloque patient, que en bronze se guardó serializado como texto JSON para poder escribirlo en Parquet. Para extraerlos hay que hacer la operación inversa, convertir ese texto de vuelta a diccionario con json.loads, y de ahí leer los campos.
Es el desanidado que bronze no hace a propósito: bronze conserva el dato tal como vino, y silver lo desarma para dejarlo listo para analizar.
Se usa .get() en lugar de acceder directo al campo porque no todos los reportes traen esos datos; .get() devuelve nulo cuando faltan en vez de cortar el proceso.

DOCKER:
Orquestación con Airflow en Docker

Bajé el docker-compose.yaml oficial de la documentación de Airflow 3.4.0, que levanta todos los servicios: Postgres de metadatos, scheduler, dag processor, api server y worker.
La imagen oficial de Airflow no trae las librerías que usa mi código, así que armé mi propia imagen con un Dockerfile: parte de la de Airflow 3.4.0 y le suma pandas, pyarrow, requests y duckdb. En el compose cambié la línea image por build, así usa mi imagen en vez de la oficial.

También cambié dos cosas más en el compose: que monte mis carpetas src/ y data/, así Airflow ve mi código y guarda los datos donde yo los veo, y que no cargue los DAGs de ejemplo.

Creé las carpetas dags/, logs/, config/ y plugins/ en la raíz, que el compose monta en los contenedores. En dags/ va el DAG y en logs/ quedan los logs de cada corrida; las otras dos las pide el compose aunque no las use. Solo dags/ se sube al repo.

Variables de entorno
El proyecto necesita un archivo .env en la raíz. No se sube porque tiene secretos. Para crearlo hay que copiar .env.example, renombrarlo a .env y completar FERNET_KEY con una clave propia, que se genera con: python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"

Tiene dos variables. AIRFLOW_UID es el usuario con el que corren los contenedores. FERNET_KEY es la clave que usa Airflow para encriptar las conexiones y variables que guarda. No hace falta ninguna otra credencial: openFDA no pide API key y DuckDB es un archivo local sin usuario.

Cómo levantarlo
Con el .env creado:
docker compose up airflow-init
docker compose up -d
El primero inicializa la base de metadatos y crea el usuario, el segundo levanta todo en segundo plano. La interfaz queda en http://localhost:8080 con usuario y contraseña airflow.

Backfill:
Carga histórica día por día (backfill). La historia no se carga con un proceso aparte, sino corriendo el mismo DAG diario una vez por cada día del pasado. Así hay un solo código para la carga inicial y para la incremental, y si un día falla se reintenta solo ese día.

Además, cargar todo el rango en una sola consulta no es posible: openFDA permite un skip de hasta 25.000, y tres meses son unos 420.000 reportes. Lo verifiqué pidiendo un rango de tres meses con skip=26000, y la API respondió con error.
Una corrida por vez. El DAG tiene max_active_runs=1, así que Airflow procesa una fecha a la vez y no varias en paralelo. Lo hice porque silver escribe en DuckDB, y DuckDB no deja que dos procesos escriban en el mismo archivo al mismo tiempo: si varias corridas cargaran a la vez, chocarían y fallarían.
El costo es que el backfill tarda más, alrededor de una hora para tres meses en lugar de unos pocos minutos. Pero es algo que corre solo y una vez, y en el día a día no cambia nada, porque Airflow corre una sola fecha por día. Además, ir de a una hace los logs más fáciles de seguir y le pega más despacio a la API.
Con un warehouse que admite escrituras simultáneas, como Redshift, se podría paralelizar el backfill.
Cargué la historia de julio a septiembre de 2026 con la opción Backfill de Airflow: 92 corridas, una por día, de a una por vez. Usé "Missing Runs" para que no repitiera las fechas que ya estaban cargadas. Cada día tarda entre 10 segundos y un minuto según cuántos reportes tenga, así que el backfill completo lleva alrededor de una hora.


Reintentos. El DAG tiene configurados 2 reintentos con 5 minutos de espera entre cada uno, para las dos tareas. Si una tarea falla, Airflow espera 5 minutos y la vuelve a intentar, hasta 3 intentos en total.
Elegí 2 porque los errores pasajeros, como un problema momentáneo de la API o un corte de red, casi siempre se resuelven en uno o dos intentos más. Si después de tres sigue fallando, probablemente no sea pasajero sino un problema real, y prefiero que quede en rojo para enterarme. Elegí 5 minutos para darle tiempo a la API a recuperarse y salir de la ventana del límite de llamadas por minuto, sin atrasar demasiado el pipeline: en el peor caso, un día tarda 10 minutos más.
Los reintentos no arreglan los errores que se repiten siempre igual: el día 23 de julio falló porque ningún reporte traía la columna reportduplicate, y eso fallaría en los tres intentos. Eso se resolvió en el código.