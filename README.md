# drug-safety-pipeline

Pipeline de datos que trae los reportes de eventos adversos de medicamentos que publica la FDA de Estados Unidos, los transforma y los deja listos para analizar. Cada reporte es un caso: una persona a la que le pasó algo mientras tomaba uno o más medicamentos.
Corre todos los días orquestado por Airflow, procesa un día por corrida y tiene cargados seis meses de historia, de abril a septiembre de 2026: 714.171 reportes.


## Arquitectura

Los datos pasan por tres capas:

- **Bronze**: los reportes tal como vienen de la API, guardados en archivos Parquet, uno por día.
- **Silver**: tres tablas en DuckDB, reportes, medicamentos y reacciones, con los datos desarmados, limpios y con sus tipos correctos. Se arma con pandas. Los reportes con problemas van a una cuarta tabla, de cuarentena.
- **Gold**: tres vistas listas para consumir, armadas con dbt: reportes por día, sustancias más reportadas y reacciones más reportadas. dbt también corre tests sobre los datos y guarda el historial de versiones de cada reporte.

Airflow corre el pipeline todos los días, en cuatro tareas: bronze, silver, lookback y dbt. El lookback revisa si la FDA actualizó la base y, si lo hizo, reprocesa los últimos dos trimestres. Todo se levanta con Docker.

```
API openFDA → bronze (Parquet) → silver (DuckDB, pandas) → gold (DuckDB, dbt)
```

## Cómo correrlo
Necesitás tener instalados Git, Docker Desktop y uv, y Docker Desktop abierto.

**1.** Abrí una terminal, puede ser la de VS Code, y cloná el repo pegando esto en la terminal:

```
git clone https://github.com/lrodriguezpirotta-lgtm/drug-safety-pipeline.git
cd drug-safety-pipeline
```

La primer línea baja el proyecto de GitHub a tu máquina. La segunda te mete adentro de la carpeta que se creó: todos los comandos que siguen se corren desde ahí.

**2.** Creá el archivo `.env` copiando la plantilla que ya hay, que se llama `.env.example`, con el siguiente comando:

Este comando copia la plantilla y la renombra a .env

```
cp .env.example .env
```
Completá las dos claves:

- `FERNET_KEY`: una clave propia para Airflow. La generas corriendo el siguiente comando en la terminal:

```
uv run python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```
Copia el resultado y pegalo en el archivo

- `OPENFDA_API_KEY`: una key de openFDA. Es gratis y se pide en https://open.fda.gov/apis/authentication/. Si preferís, te paso la mía por privado.

**3.** Levantá Airflow:

```
docker compose up airflow-init
docker compose up -d
```

El primero inicializa la base de Airflow y crea el usuario. El segundo levanta todo en segundo plano. Pegalo y correlo en la terminal

**4.** Una vez que hayas levantado Docker, entrá a http://localhost:8080, con usuario y contraseña `airflow`.

**5.** Activá el DAG drug_safety_pipeline con el botón que está al lado del nombre. Después cargá la historia: botón de play, Backfill, del 31 de marzo 00:00 al 30 de septiembre de 2026 23:59 , con Missing Runs, que es la opción que viene marcada. Arranca el 31 de marzo para que entre el 1 de abril, por la diferencia de zona horaria. Tarda alrededor de dos horas. Si querés probar con un solo día, usá Single Run con la fecha que quieras.

**6.** Para ver los datos cargados, abrí la base desde la terminal. Este comando muestra los primeros días de la vista de reportes por día corriendo esto en la terminal:

```
uv run python -c "import duckdb; print(duckdb.connect('data/warehouse.duckdb').sql('SELECT * FROM gold_reportes_por_dia ORDER BY receivedate LIMIT 10'))"
```

Las otras dos vistas son `gold_sustancias_mas_reportadas` y `gold_reacciones_mas_reportadas`. El historial de versiones de cada reporte está en la tabla `snapshot_reportes`.

Si querés usar Airflow mientras consultás, esperá a que no haya ninguna corrida activa: DuckDB no deja que dos procesos usen la base al mismo tiempo.

### Sin levantar Airflow

Algunas cosas se pueden correr directo en tu compu, sin Docker ni Airflow.

**Los tests y el linting:**

```
uv sync
uv run pytest
uv run ruff check .
```
**Para correr dbt**, ejecutá esto en la terminal:

```
uv run dbt build --project-dir dbt --profiles-dir dbt
```

Arma las vistas de gold, corre los tests de dbt y el snapshot, igual que la última tarea del DAG. Los dos `dir` le indican a dbt que su proyecto y la configuración de la conexión a la base están en la carpeta `dbt`.

**Atajos con make.** Si tenés `make` instalado, los comandos más usados tienen atajo:


- `make install`: Instala las dependencias 
- `make test`: Corre los tests 
- `make lint`: Corre ruff 
- `make init`: Inicializa Airflow 
- `make up`: Levanta Airflow 
- `make down`: Apaga Airflow 

## Qué hace cada archivo
**El pipeline**, en `src/drug_safety_pipeline/`:

- `extract.py`: Habla con la API de openFDA: trae los reportes de un día paginando de a 1000, la última fecha publicada y la fecha de la última actualización 
- `bronze.py`: Guarda los reportes de un día tal como vienen, en un Parquet. Si el día viene vacío, aplica el control de frescura 
- `silver.py`: Lee el Parquet de bronze, separa los reportes con problemas en cuarentena, arma las tablas de reportes, medicamentos y reacciones, y las carga en DuckDB 
- `lookback.py`: Detecta si la FDA actualizó la base y, si lo hizo, reprocesa los últimos dos trimestres

**La orquestación:**

- `dags/drug_safety_dag.py`: El DAG de Airflow: corre bronze, silver, lookback y dbt, en ese orden, una vez por día.
- `Dockerfile`: Arma la imagen de Airflow con las librerías del pipeline, y dbt en un entorno aparte 
- `docker-compose.yaml`: Levanta todos los servicios de Airflow y comparte con ellos las carpetas del proyecto 

**dbt**, en `dbt/`:

- `dbt_project.yml`: Hace la configuración del proyecto de dbt
- `profiles.yml`: Dónde está la base: el archivo de DuckDB
- `models/staging/`: Las fuentes de silver, una vista de staging por tabla, y los tests de dbt 
- `models/marts/`: Las tres vistas de gold 
- `snapshots/`: El snapshot que guarda el historial de versiones de cada reporte 

**Tests y herramientas:**

- `tests/`: Hace los tests de bronze, silver, la cuarentena, el control de frescura y el lookback 
- `scripts/recargar_silver.py`: Reconstruye silver desde bronze sin llamar a la API, para cuando cambia la estructura de una tabla 
- `.github/workflows/ci.yml`: corre ruff y los tests en cada push y cada PR 
- `Makefile`: Atajos para los comandos más usados 
- `pyproject.toml` y `uv.lock`: Las dependencias del proyecto, con las versiones exactas 
- `.env.example`: La plantilla de las variables de entorno 

La carpeta `data/`, con los Parquet y la base de DuckDB, no se versiona: se genera al correr el pipeline.

## Decisiones de diseño
### La fuente: openFDA
**Por qué openFDA.** Es una API temporal y con volumen. Tiene granularidad diaria: si filtro por `receivedate`, cada día devuelve reportes distintos. Tiene historia desde el 24/12/1986, unos 4.700 reportes por día y más de 21 millones en total.

**Cómo publica.** Según la documentación de openFDA, la base se actualiza cada tres meses, con un atraso de unos tres meses en los datos. Lo verifiqué: la última actualización fue el 28/10/2026, con datos hasta el 30/09/2026.

**Un día por corrida.** Como el atraso varía entre uno y cuatro meses según el momento del trimestre, pedir "lo de hace 45 días" funcionaría en algunos momentos y vendría vacío en otros. Por eso el DAG procesa un día por corrida, usando la fecha que le asigna Airflow, y los días que todavía no se publicaron terminan en verde sin cargar nada.

**Paginación.** openFDA devuelve como máximo 1000 reportes por llamada, así que para traer un día completo pido de a 1000 con el parámetro `skip`, hasta que una tanda viene con menos de 1000, que significa que ya no quedan más. Un día típico son unas 5 llamadas.

**API key.** Sin key, openFDA no deja pedir de a 1000: el máximo real es 999. Además limita a 1000 llamadas por día, que con el backfill quedaba justo. Con key, el límite pasa a 120.000 llamadas por día. La key va en el `.env` y se lee con `python-dotenv`.

**La historia se carga con el mismo mecanismo.** No hay un proceso aparte para la carga inicial: es correr el mismo DAG diario una vez por cada día del pasado, con el backfill de Airflow. Así hay un solo código, y si un día falla se reintenta solo ese día. Además, cargar todo el rango en una sola consulta no es posible: openFDA permite un `skip` de hasta 25.000, y seis meses son más de 700.000 reportes. Lo verifiqué pidiendo un rango largo con `skip=26000`, y la API respondió con error.

**Alcance.** Cargué seis meses, de abril a septiembre de 2026: 183 días y 714.171 reportes. En la clase de Airflow se comentó que con 3 a 6 meses de historia alcanza. Elegí seis para que la ventana del lookback, que reprocesa los últimos dos trimestres, caiga siempre sobre datos ya cargados.

### Bronze
**Guarda el dato tal como vino.** Bronze no transforma nada: guarda los reportes exactamente como los devuelve la API, para poder volver a procesarlos si algo cambia más adelante, sin tener que pedírselos de nuevo a la FDA.

**Los bloques anidados se guardan como texto JSON.** Varias columnas de cada reporte vienen anidadas, con listas y diccionarios adentro: `patient`, `primarysource`, `sender`, `receiver` y `reportduplicate`. Los reportes tienen estructuras variables: uno trae el sexo del paciente y otro no, uno trae un bloque y otro no. Guardar eso como columnas anidadas en Parquet es frágil, porque el tipo de cada columna puede cambiar de un día a otro. Por eso las convierto a texto con `json.dumps`: se conserva el original tal cual, y el desarmado se hace en silver.

**Un archivo por día.** Cada fecha se guarda en su propio Parquet, nombrado con esa fecha, por ejemplo `bronze_20260901.parquet`. Así, procesar dos veces el mismo día pisa el archivo en vez de duplicar los datos: es lo que hace a bronze idempotente.

**La lista de columnas anidadas es fija, y las que faltan se crean vacías.** Las cinco columnas a convertir están declaradas en una lista, en vez de detectarlas en cada corrida, para que todos los archivos tengan siempre la misma estructura. En el backfill descubrí que hay días en que ningún reporte trae alguna de ellas: por ejemplo, `reportduplicate` solo aparece si un reporte es duplicado de otro. Si una columna de la lista no viene, se crea vacía en lugar de romper. Es lo que en la clase de ingesta se llamó schema evolution: aceptar que la fuente puede cambiar, y tratar las diferencias según lo que representan.

**Bronze guarda la última versión de cada día.** Si la FDA corrige un reporte y vuelvo a procesar ese día, el archivo se pisa y la versión anterior se pierde. El historial de versiones lo guarda el snapshot de dbt, en gold.

### Silver

**Tres tablas separadas.** Cada reporte trae una lista de medicamentos y otra de reacciones. Cruzarlas en una sola tabla multiplicaría las filas y armaría relaciones que no existen: un reporte con 5 reacciones y 2 medicamentos daría 10 filas, y contar filas ya no sería contar reportes. Además, el dato no dice qué medicamento causó qué reacción: sabemos que alguien tomaba A, B y C, y que le pasó 1 y 2, pero no si fue uno, la combinación, o ninguno. Por eso armé tres tablas, unidas por el `safetyreportid`:

- **reportes**: una fila por caso, con la fecha, el país, si fue grave y de qué tipo, el laboratorio, y el sexo, la edad y la unidad de la edad del paciente. Es la que da el denominador, porque cuenta casos únicos.
- **medicamentos**: una fila por cada medicamento de cada reporte, con su sustancia activa, indicación, dosis y si fue marcado como sospechoso.
- **reacciones**: una fila por cada reacción de cada reporte, con cómo terminó.

Uniéndolas por el id se puede ver qué medicamentos aparecen en los reportes de una reacción, pero eso es co-ocurrencia: aparecen juntos en el mismo caso, no que uno causó al otro.

**Cómo se desarman.** El bloque `patient`, que en bronze quedó como texto, se vuelve a convertir en diccionario con `json.loads`. De ahí salen el sexo y la edad, y las listas de medicamentos y reacciones, que se separan en una fila por elemento con `explode`. Uso `.get()` en vez de acceder directo a cada campo, porque no todos los reportes traen todo: si falta, queda vacío en vez de cortar el proceso.

**Los tipos.** La fecha se convierte a fecha sin `errors="coerce"`: si una viniera mal escrita, prefiero que el pipeline falle y enterarme. La edad se convierte a número con `coerce`, porque ahí un valor raro es esperable y se convierte en vacío. Y guardo también la unidad de la edad: la mayoría viene en años, pero hay miles en décadas y cientos en meses, y sin la unidad un 6 podría ser 6 años o 60.

**Por qué DuckDB y no Redshift.** Cuando armé silver, las credenciales de Redshift todavía no habían llegado, y la cátedra aclaró que Redshift no era obligatorio. DuckDB es, como Redshift, una base analítica y columnar, pensada para consultar muchos datos. Para este volumen alcanza de sobra, no necesita servidor ni credenciales, y lee Parquet directo. La contra es que no deja que dos procesos escriban a la vez, y eso define cómo está armado el DAG.

**Por qué pandas y no Spark.** Cada corrida procesa un día, unos 4.000 reportes, que entran cómodos en memoria. Spark tiene sentido cuando los datos no entran en una sola máquina.

**Idempotencia con delete+insert.** Cada corrida borra las filas de su fecha y vuelve a insertar el día completo. Así, procesar dos veces el mismo día no duplica nada, y si la FDA corrigió algo, queda la versión nueva. Es lo que en dbt se llama `delete+insert`.

**Si cambia la estructura de una tabla**, `scripts/recargar_silver.py` reconstruye silver leyendo los archivos de bronze, sin volver a llamar a la API. Lo usé cuando agregué la unidad de la edad.


### Gold con dbt

**Por qué dbt.** Gold es SQL puro: agregar y contar. En una primera versión, ese SQL vivía como texto dentro de un archivo de Python. dbt organiza el SQL en un archivo por vista, y suma tres cosas que antes no tenía:

- **Tests sobre los datos**, que se escriben en un archivo de configuración, sin programarlos. Por ejemplo: que ningún reporte venga sin id, que no haya ids repetidos, o que cada medicamento pertenezca a un reporte que existe. No son lo mismo que la cuarentena de silver: la cuarentena revisa los reportes de un día antes de cargarlos, y los tests de dbt revisan las tablas completas, con todos los días, después. La diferencia se explica en la sección de calidad de datos.
- **El orden lo decide dbt.** Como cada vista dice de cuál lee, dbt sabe que tiene que armar primero `stg_reportes` y después `gold_reportes_por_dia`, que depende de ella. No hay que indicarle el orden a mano.
- **Snapshots**, para guardar el historial de versiones de cada reporte.

pandas y dbt se complementan: pandas hace lo que en SQL sería incómodo, como desarmar el JSON en silver, y dbt organiza el SQL de gold.

**Cómo está organizado.** Sigue las capas que se vieron en la clase de dbt:

- **Fuentes**: las tablas de silver, declaradas en `sources.yml`, porque no las crea dbt sino `silver.py`.
- **Staging**: una vista por tabla de silver, `stg_reportes`, `stg_medicamentos` y `stg_reacciones`. Son la puerta de entrada a dbt: las vistas de gold nunca leen silver directo, así que si algo cambia en silver se ajusta en un solo lugar.
- **Marts**: las tres vistas de gold, que leen de staging con `ref`. Con eso dbt sabe que tiene que armar staging antes que gold.

No uso una capa intermedia porque silver ya entrega los datos limpios, y las vistas de gold son agregaciones directas sobre staging.

**Las vistas.** Reportes por día, con la cantidad de casos graves; sustancias más reportadas; y reacciones más reportadas. Las de sustancias y reacciones cuentan reportes distintos con `COUNT(DISTINCT safetyreportid)`, porque un mismo reporte puede mencionar dos veces el mismo medicamento, y contar filas inflaría los números.

**Vistas y no tablas.** Una vista recalcula el resultado cada vez que se consulta, así que siempre refleja lo último que hay en silver. Una tabla guarda el resultado ya calculado: se consulta más rápido, pero hay que recrearla cada vez que se carga un día nuevo. Las tablas convienen con muchos datos o en un warehouse donde se paga por consulta, porque el cálculo se hace una sola vez. Con este volumen y DuckDB local, la vista alcanza. Si hiciera falta, pasar a tabla es cambiar una palabra en la configuración de dbt.

**Cómo lo corre Airflow.** La última tarea del DAG corre `dbt build`, que hace todo en orden: arma staging, corre los tests, arma gold y corre el snapshot. Si un test falla, gold no se arma, así un dato malo no llega a lo que se consume. dbt está instalado en la imagen de Airflow en un entorno aparte, para que sus librerías no se mezclen con las de Airflow, y con la misma versión de DuckDB que usa silver, porque los dos abren el mismo archivo.

#### Historial de versiones: la SCD2

La FDA corrige reportes, y cada corrección llega como una versión nueva del mismo reporte. Silver guarda solo la última, y bronze pisa el archivo del día. Para no perder las versiones anteriores, un snapshot de dbt guarda el historial completo de cada reporte, en la tabla `snapshot_reportes`.

El snapshot identifica cada reporte por su `safetyreportid` y detecta un cambio cuando cambia la `safetyreportversion`. Cuando llega una versión nueva, no pisa la anterior: le pone una fecha de fin en `dbt_valid_to`, y abre una fila nueva con la versión actual, con `dbt_valid_from` y sin fecha de fin. Así cada versión queda guardada con el período en que fue la vigente.

La primera vez que corrió, copió los 714.171 reportes, todos vigentes. A partir de ahí, cada corrección que traiga el lookback suma una fila. Es lo que me sugirió la cátedra cuando consulté por las versiones de bronze: tener todos los cambios y armar una SCD sobre eso.

### Orquestación

**El DAG.** Corre una vez por día, en cuatro tareas: bronze, silver, lookback y dbt. El DAG no hace el trabajo: solo decide cuándo y en qué orden. Cada tarea llama a la función `main` de su archivo, por ejemplo `silver.main(fecha)`, y la última corre `dbt build`. Como todo el trabajo está en esos archivos y no en el DAG, se puede probar con tests sin levantar Airflow, y la CI los corre en cada PR.

**La fecha la da Airflow, no el día de hoy.** Cada corrida procesa la fecha que le asigna Airflow, `data_interval_start`, convertida al formato `AAAAMMDD`. Si usara la fecha de hoy, reintentar una corrida vieja o hacer un backfill traería los datos equivocados. En Airflow 3, el nombre de cada corrida es el día que procesa: `backfill__2026-07-02` procesa el 2 de julio. Airflow trabaja en UTC, y por eso el backfill del README arranca el 31 de marzo a las 00:00 en hora argentina: así entra el 1 de abril.

**Una corrida por vez.** El DAG tiene `max_active_runs=1`, así que Airflow procesa una fecha a la vez y no varias en paralelo. DuckDB no deja que dos procesos escriban en el mismo archivo al mismo tiempo: si varias corridas cargaran a la vez, chocarían y fallarían. El costo es que el backfill tarda más, unas dos horas para seis meses, pero en el día a día no cambia nada. Con un warehouse que admita escrituras simultáneas, como Redshift, se podría paralelizar.

**Un solo DAG.** Lo habitual es separar la ingesta y la transformación en dos DAGs. Acá los dejé en uno porque dos DAGs podrían correr al mismo tiempo y chocar en DuckDB, y `max_active_runs` solo ordena las corridas de un mismo DAG.

**Reintentos.** Cada tarea tiene 2 reintentos, con 5 minutos de espera entre cada uno. Los errores pasajeros, como un problema momentáneo de la API o un corte de red, casi siempre se resuelven en uno o dos intentos más. Si después de tres sigue fallando, probablemente sea un problema real, y prefiero que quede en rojo para enterarme. Los 5 minutos le dan tiempo a la API a recuperarse, sin atrasar demasiado el pipeline. Los reintentos no arreglan los errores que se repiten siempre igual: el 24 de julio el backfill falló porque ningún reporte traía una columna opcional, y eso se resolvió en el código.

**Variable de Airflow.** El límite de días sin datos del control de frescura, 150 por defecto, se configura con la Variable `max_dias_sin_datos`. Si la FDA cambia su ritmo de publicación, se ajusta desde la interfaz de Airflow, sin tocar el código. La Variable se lee adentro de la tarea y no arriba del archivo, para que Airflow no la consulte cada vez que relee el DAG. 

**Lookback.** La FDA publica cada tres meses, y en cada publicación puede corregir reportes de días que ya están cargados. Como el pipeline procesa un día por corrida y nunca vuelve atrás, esas correcciones no llegarían, y los días que corrieron vacíos porque todavía no estaban publicados quedarían vacíos para siempre. Por eso, todos los días, una tarea le pregunta a la API la fecha de su última actualización, el campo `last_updated`, y la compara con la que se guardó la vez anterior en una tabla de control en DuckDB. Si es la misma, no hace nada. Si cambió, reprocesa el trimestre de la última fecha publicada y el anterior, con el `delete+insert` de siempre: lo viejo se reemplaza por lo corregido, y los días vacíos se llenan.

Algunas decisiones del lookback:
- Uso `last_updated` y no la fecha del último reporte para no depender de que las correcciones lleguen solo con las publicaciones trimestrales, algo que dice la documentación pero que no pude verificar.
- La ventana va por trimestres y no por una cantidad fija de días, porque la FDA publica y corrige por trimestre. Una ventana fija de días conviene cuando la fuente corrige los datos recientes, que no es este caso.
- No reprocesa toda la historia, porque con el tiempo dejaría de escalar.
- La primera vez que corre, solo guarda la fecha, porque los datos recién cargados ya están al día.
- La fecha nueva se guarda al final: si el reproceso falla a la mitad, al día siguiente lo intenta de nuevo.
- Va después de silver, para que primero se cargue el día de hoy, y antes de dbt, para que gold se arme con todo ya corregido.

## Calidad de datos

**Días sin datos.** Cuando un día todavía no se publicó, la API responde un 404 con el código `NOT_FOUND`. Solo ese caso se toma como "sin datos": la tarea termina en verde sin cargar nada. Cualquier otro error, como un 404 distinto, un problema de la API o una consulta mal armada, sigue fallando. Así un error real no pasa como si fuera un día vacío.

**Control de frescura.** Que un día venga vacío es normal en esta fuente, pero si la FDA dejara de publicar, todos los días vendrían vacíos y el pipeline seguiría en verde sin avisar. Por eso, cuando un día viene vacío, comparo esa fecha con la última fecha publicada por la FDA:

- **Si el día es anterior o igual a la última publicada → falla.** La FDA ya publicó ese día, así que tendría que tener datos.
- **Si es posterior, por más de 150 días → falla.** Ya tendrían que haber publicado al menos un trimestre más: la FDA dejó de publicar.
- **Si es posterior, por menos de 150 días → pasa.** Todavía no lo publicaron, y es lo esperable.

Los 150 días salen de un cálculo: la FDA publicó el 28/10 los datos hasta el 30/09, o sea con 28 días de demora. El peor caso normal es justo antes de una publicación: un trimestre de 92 días más esa demora, unos 120 días. Le sumé 30 de margen, porque la documentación aclara que el atraso puede variar. La comparación es contra la fecha procesada y no contra el día de hoy, así reprocesar un día da siempre el mismo resultado. Y la corrida diaria, que procesa la fecha de hoy, es la que avisaría si la FDA dejó de publicar.

**Cuarentena.** Antes de cargar silver, reviso cada reporte. Los que tienen algún problema van a la tabla `cuarentena`, con el motivo, y el resto se carga normal:

- **Nulos**: sin `safetyreportid`, o sin al menos un medicamento y una reacción. Sin eso, el reporte no sirve para analizar.
- **Duplicados**: el mismo `safetyreportid` repetido en el día. Como no se puede saber cuál es el bueno, van todos.
- **Rangos**: el sexo tiene que ser uno de los códigos de la FDA, 0, 1 o 2, o venir vacío; y la edad no puede ser negativa. No puse un máximo de edad, porque depende de la unidad.

Si los reportes en cuarentena superan el 1% del día, el pipeline frena: ya no es un caso puntual, sino que algo se rompió, por ejemplo un cambio en la fuente. En los 714.171 reportes cargados no fue ninguno a cuarentena; los casos están probados con tests que arman reportes con cada falla.

**Tests de dbt.** Además de la cuarentena, dbt corre tests sobre las tablas ya cargadas, antes de armar gold. Se solapan en parte, pero revisan en otro momento y sobre otra cosa:

| | Cuarentena, en silver | Tests de dbt |
|---|---|---|
| Cuándo | Antes de cargar, cada día | Después de cargar |
| Sobre qué | Los reportes de ese día | Las tablas completas, con todos los días |
| Si encuentra algo | Separa los reportes, o frena si son muchos | Frena antes de armar gold |

Por eso dbt detecta cosas que la cuarentena no puede. Por ejemplo, un mismo `safetyreportid` en dos días distintos: el id identifica al reporte, no al paciente, así que si la misma persona hace otro reporte otro día, ese reporte tiene un id distinto y no hay problema. Pero un id repetido significa que el mismo reporte quedó cargado dos veces, y gold lo contaría doble. O un medicamento sin su reporte. En esos casos, dbt frena antes de armar gold. La cuarentena cuida la entrada, y dbt verifica el resultado.


**Nulos que se aceptan.** No todos los reportes traen los datos del paciente: el 18,7% no trae el sexo y el 38,4% no trae la edad. Es una fuente de notificación espontánea, y quien reporta informa lo que sabe. Esos vacíos se dejan como nulos, porque el dato realmente falta, y completarlo con un valor inventado sería peor. Cualquier análisis por sexo o edad se hace sobre los reportes que sí los tienen.

## Tests, CI y herramientas


**Tests.** Hay 13 tests unitarios en `tests/`, que corren con pytest:

- **bronze**: que las columnas anidadas se guarden como texto y que se respete la cantidad de filas.
- **silver**: que un reporte con varias reacciones se separe en una fila por reacción.
- **cuarentena**: que los reportes sin id, con id duplicado, sin medicamento o reacción, o con sexo o edad inválidos vayan a cuarentena con el motivo correcto, y que el resto se cargue.
- **control de frescura**: los tres casos, un día ya publicado sin datos, un día reciente sin datos, y demasiado tiempo sin publicaciones.
- **lookback**: la ventana de dos trimestres, y los tres casos: primera vez, sin novedades, y una actualización nueva.

Varios de esos casos no se pueden ver con datos reales: en los 714.171 reportes cargados ninguno fue a cuarentena, y la próxima publicación de la FDA es posterior a la entrega. Por eso los tests reemplazan las llamadas a la API y a DuckDB con `monkeypatch`, y arman a mano los datos de cada caso. Así no dependen de internet ni de la API key, y la CI los puede correr.

En el `pyproject.toml`, pytest está configurado para buscar tests solo en la carpeta `tests/`. Sin eso, recorría todo el proyecto y fallaba al entrar a los logs de Airflow, que tienen archivos que Windows no puede leer.

Además de estos 13, dbt tiene sus propios 8 tests sobre las tablas cargadas, explicados en la sección de calidad de datos.

**Integración continua.** En cada push y cada PR, GitHub Actions levanta una máquina limpia, instala las dependencias con las versiones exactas del `uv.lock`, y corre ruff y los tests. Así se verifica que el proyecto funcione desde cero, en una máquina que no es la mía, y no se puede mergear un PR que rompa algo. En `main`, además, arma el paquete con `uv build`.

**Linting con ruff.** Ruff detecta errores comunes y lo que no sigue las convenciones de Python: imports sin usar o desordenados, variables que no se leen. Lo corro en mi compu antes de subir cambios, y además corre solo en la CI, en cada push y cada PR, antes de los tests: si encuentra algo, el PR queda en rojo. Lo que encuentra lo corrijo a mano, salvo cosas simples como el orden de los imports, que ruff arregla solo con `--fix`.

**Docstrings con chequeo automático.** Escribí un docstring para cada módulo y cada función, siguiendo la norma PEP 257. Ruff verifica que estén, y como corre en la CI, si alguien agrega una función sin documentar, el PR falla. En los tests no se piden, porque el nombre de cada test ya dice qué prueba.

**Un PR por cada cambio.** Cada parte del proyecto se hizo en una rama propia y entró a `main` con un PR, con descripción y la CI en verde.

**Makefile.** Atajos para los comandos más usados, listados en "Cómo correrlo".

## Manejo de secretos

**El `.env`.** El proyecto necesita tres variables, que van en un archivo `.env` en la raíz:

- `AIRFLOW_UID`: el usuario con el que corren los contenedores de Airflow.
- `FERNET_KEY`: la clave que usa Airflow para encriptar las conexiones y variables que guarda.
- `OPENFDA_API_KEY`: la key de la API de openFDA.

El `.env` no se sube al repositorio, porque tiene claves: está en el `.gitignore`. Lo que sí se sube es `.env.example`, una plantilla con los nombres de las tres variables y sin los valores, para que quien clone el proyecto sepa qué tiene que completar. La key de openFDA se puede pedir gratis, o se la paso por privado a quien corrija.

**Una clave que se subió sin querer.** Sin querer subí al repositorio una Fernet Key de Airflow: estaba adentro del archivo `config/airflow.cfg`, que Airflow genera solo, y esa carpeta todavía no estaba en el `.gitignore`. GitGuardian lo detectó y me avisó. Generé una clave nueva, la pasé al `.env`, y saqué `config/` y `.env` del repositorio. La clave vieja quedó en el historial de Git, pero ya no se usa: al cambiarla, dejó de servir. Lo consulté en la clase de consulta y me pidieron que lo aclarara acá.

La key de openFDA nunca se subió: la agregué al `.env` cuando ya estaba fuera del repositorio.

## Hallazgos

Algunas cosas que muestran los datos, sobre los 714.171 reportes de abril a septiembre de 2026:

**El fin de semana entran cuatro veces menos reportes.** Un día de semana tiene en promedio 4.949 reportes, y un día de fin de semana, 1.265. Lo vi primero en el backfill, porque las corridas de los sábados y domingos tardaban mucho menos, y lo confirmé con la vista de reportes por día. Tiene sentido: los reportes los cargan personas y empresas, que trabajan de lunes a viernes.

**Más de la mitad de los reportes son graves.** El 51,2% de los reportes está marcado como grave: con muerte, hospitalización, riesgo de vida o discapacidad.

**Hay más reportes de mujeres que de hombres.** De los reportes que traen el sexo del paciente, el 62,6% es de mujeres y el 37,4% de hombres: 363.412 contra 217.041. El 18,7% restante no trae el dato.

**Las sustancias más reportadas** son el dupilumab, un medicamento para la dermatitis y otras enfermedades inflamatorias, con 79.198 reportes; la tirzepatida, con 40.218, y la semaglutida, con 27.415, las dos para la diabetes y el descenso de peso; el paracetamol, con 18.169; y la prednisona, con 16.006.

**Las reacciones más reportadas** son "Off label use", 39.253; "Drug ineffective", 37.289; náuseas, 26.971; "Product dose omission issue", 25.213; y muerte, 24.311. Las dos primeras y la cuarta no son síntomas sino categorías de reporte: usar un medicamento para algo distinto de lo aprobado, que no haya hecho efecto, y haberse salteado dosis.

**Cómo leer estos números.** Más reportes no significa más peligro. Un medicamento muy usado junta más reportes simplemente porque lo toma más gente, y algunos laboratorios tienen programas de seguimiento de pacientes que generan muchos reportes. Además, que una reacción aparezca en el mismo reporte que un medicamento no quiere decir que el medicamento la haya causado: es co-ocurrencia, no causalidad. Lo que estas vistas muestran es el volumen de reportes, no el riesgo de cada medicamento.

## Limitaciones y mejoras

**El historial de versiones está incompleto.** Si la FDA corrige un reporte y vuelvo a procesar ese día, el archivo de bronze se pisa, y silver queda con la versión nueva. El historial lo guarda el snapshot de dbt, pero solo de la tabla de reportes, no de las de medicamentos y reacciones.

No hice snapshots de esas dos porque un snapshot necesita una clave que identifique cada fila, para saber si cambió entre una corrida y otra. En reportes, el `safetyreportid` no se repite: identifica cada fila. En medicamentos y reacciones, en cambio, un mismo reporte tiene varias filas, y hasta puede repetir el mismo medicamento con distinta dosis: el `safetyreportid` dice a qué reporte pertenece cada fila, pero no distingue una de otra. 
Aun así, el snapshot de reportes cubre lo más importante. Las correcciones que más pesan son las del reporte mismo: por ejemplo, un caso que llegó como no grave y después se corrige porque el paciente fue hospitalizado o murió. Las métricas de gold, como los casos graves por día, salen de esa tabla, así que se puede saber cómo eran antes de una corrección. Y aunque la corrección sea en los medicamentos o las reacciones, el reporte cambia de versión, y queda registrado cuándo se corrigió. Lo que no queda es el detalle de cómo eran en la versión anterior. Para eso, lo correcto sería que bronze acumule cada versión del reporte completo, con la fecha en que se bajó: así el historial entero quedaría guardado, y se podría reconstruir todo desde el crudo.

**El historial empieza en la primera carga.** La API devuelve cada reporte en su versión actual, no sus versiones anteriores. Por eso el snapshot arrancó con una sola versión de cada reporte: las correcciones previas a la carga no se pueden recuperar.

**El lookback todavía no se vio funcionar con datos reales.** La próxima publicación de la FDA es posterior a la entrega, así que el caso en que detecta una actualización y reprocesa está probado con tests que lo simulan, no con una publicación real.

**El lookback reprocesa dos trimestres enteros.** Funciona, pero rehace muchos días que no cambiaron. Una alternativa más eficiente sería traer solo los reportes modificados, filtrando por `transmissiondate`, que cambia cuando la FDA manda una versión nueva. No lo implementé porque no pude verificar que ese campo cambie en cada corrección.

**DuckDB limita cómo se organiza el DAG.** Como no admite dos escrituras a la vez, el pipeline corre de a una fecha y en un solo DAG. Con un warehouse como Redshift se podría paralelizar el backfill y separar la ingesta y la transformación en dos DAGs, como se recomienda.

**Los códigos no están traducidos.** El sexo, la unidad de la edad, cómo terminó una reacción o si un medicamento es sospechoso vienen como códigos de la FDA, por ejemplo `801` para años. Se podrían traducir con tablas auxiliares, y normalizar todas las edades a años.

**dbt tiene un solo entorno.** Lo habitual es tener uno de desarrollo y otro de producción, para probar cambios sin tocar los datos reales. Acá hay uno solo, porque hay una sola base.

**Otras mejoras posibles:** un esquema estrella, con dimensiones de fechas, sustancias y reacciones; alertas por mail o Slack cuando una corrida falla; un test que le pegue a la API real, para detectar si cambia su estructura; y un escaneo de secretos dentro de la CI, además de GitGuardian.

## Extras implementados

**Modelado y datos**

| Extra | Dónde verlo |
|---|---|
| ELT en capas | Bronze guarda el crudo en Parquet, y la transformación se hace después, en silver y gold. Ver "Arquitectura" |
| Data marts | Las tres vistas de gold, creadas con SQL en DuckDB, en `dbt/models/marts/`. Ver "Gold con dbt" |
| Tabla SCD2 | El snapshot de reportes, que guarda cada versión con su período de validez, en `dbt/snapshots/`. Ver "Historial de versiones: la SCD2" |

**Calidad y operación**

| Extra | Dónde verlo |
|---|---|
| dbt con uso real | Arma gold, corre 8 tests y el snapshot, y lo ejecuta Airflow todos los días. Ver "Gold con dbt" |
| Checks de calidad propios | La cuarentena, con controles de nulos, duplicados y rangos, que frena si supera el 1% del día; y el control de frescura. Ver "Calidad de datos" |
| Airflow Variables | El límite de días sin datos, `max_dias_sin_datos`, se cambia desde Airflow sin tocar código. Ver "Orquestación" |

**Ingeniería de software**

| Extra | Dónde verlo |
|---|---|
| Linting en la CI | Ruff corre en cada push y cada PR, en `.github/workflows/ci.yml` |
| Docstrings con chequeo automático | Todos los módulos y funciones documentados, y ruff lo verifica en la CI con la norma PEP 257 |
| Múltiples PRs | Cada parte del proyecto entró a `main` con su propio PR, con descripción y la CI en verde |
| Makefile | Atajos para instalar, testear, correr ruff y levantar Airflow. Ver "Cómo correrlo" |


