# TP2 – Spark: Monitoreo de tráfico

Trabajo Práctico 2 de **Conceptos y aplicaciones en Big Data** (modalidad presencial).
Implementación en **PySpark** (RDDs) de cuatro consultas sobre los datos de geoposición de los vehículos de la ciudad de Zootopia.

**Autor:** Franco Cazalá

## Dataset

El archivo `dataset.txt` tiene un registro por línea, con los campos separados por tabulador:

```
ID_Vehiculo    Latitud    Longitud    Timestamp    Destino
```

- Un **viaje** es una serie de coordenadas que termina en un registro con **destino** (por ejemplo `Escuela`, `Museo`, `Supermercado`).
- Los registros con el campo `Destino` vacío son geolocalizaciones del trayecto (el vehículo está en movimiento).

Ejemplo:

```
905    28    28    8079
905    28    27    8088
905    24    27    8124    Escuela
```

> Se asume que la cantidad de vehículos, viajes, duración y destinos es Big Data, por eso todo el procesamiento se hace con transformaciones distribuidas de Spark y los resultados se guardan en disco.

## Estructura del repositorio

```
.
├── punto1.py      # Cantidad de viajes por vehículo
├── punto2.py      # Top 3 de tipos de destino más visitados
├── punto3.py      # Vehículos en movimiento por franja horaria
├── punto4.py      # Velocidad promedio de cada vehículo
├── dataset.txt    # Datos de entrada
├── .gitignore
└── README.md
```

## Requisitos

- Python 3.8 o superior
- Java (JDK 8, 11 o 17) instalado, lo necesita Spark
- PySpark:

```bash
pip install pyspark
```

## Cómo ejecutar

Los scripts leen `dataset.txt` desde la carpeta donde se ejecutan, así que hay que correrlos desde la raíz del repositorio:

```bash
python punto1.py
python punto2.py
python punto3.py
python punto4.py
```

También se pueden ejecutar con `spark-submit`:

```bash
spark-submit punto1.py
```

Cada script guarda su resultado en una carpeta (`salida_punto1`, `salida_punto2`, etc.). Si la carpeta ya existe de una corrida anterior, el script la borra antes de volver a escribirla.

## Descripción de cada punto

### Punto 1 – Viajes por vehículo

Se queda con los registros que tienen destino (cada uno marca el fin de un viaje), arma pares `(ID_Vehiculo, 1)` y los suma con `reduceByKey`.

- Salida: `(ID_Vehiculo, cantidad de viajes)`
- Carpeta: `salida_punto1`

### Punto 2 – Top 3 de destinos

Filtra los registros con destino, descarta el tipo `Otro`, cuenta las visitas por tipo de destino con `reduceByKey` y obtiene los 3 mayores con `top(3)`.

- Salida: `(Tipo de destino, cantidad de visitas)`
- Carpeta: `salida_punto2`

### Punto 3 – Vehículos en movimiento por franja horaria

Un vehículo está en movimiento en una franja si registra al menos **N** geolocalizaciones (sin destino) dentro de ella. La duración de la franja y N son parámetros de la consulta y se envían a los workers como **variables broadcast**.

Parámetros (editables al principio del script):

```python
duracion_franja = 3000   # duración de cada franja horaria
N = 10                   # mínimo de geolocalizaciones para considerarse en movimiento
```

Pasos: se calcula la franja de cada registro (`timestamp // duracion`), se cuenta por `(franja, vehículo)`, se filtran los que llegan a N y finalmente se cuentan vehículos distintos por franja.

- Salida: `(franja, cantidad de vehículos en movimiento)`
- Carpeta: `salida_punto3`

### Punto 4 – Velocidad promedio por vehículo

La velocidad de un viaje es el **tiempo del viaje** (timestamp de fin − timestamp de inicio) dividido la **cantidad de cuadras**. La velocidad promedio de un vehículo es el promedio de las velocidades de todos sus viajes.

Pasos:

1. Se separan los destinos (con `ID_Viaje = ID_Vehiculo_Timestamp`) de las geolocalizaciones sin destino. El RDD parseado se persiste porque se usa en dos ramas.
2. Se hace un `join` por `ID_Vehiculo` y se conservan solo los destinos con timestamp posterior o igual al de la geolocalización.
3. Para cada geolocalización se elige el destino posterior más próximo (menor timestamp), que le asigna su `ID_Viaje`.
4. Se resume cada viaje: timestamp de inicio (mínimo), de fin (máximo) y cantidad de puntos.
5. Se calcula la velocidad de cada viaje y se promedia por vehículo.

- Salida: `(ID_Vehiculo, velocidad promedio)`
- Carpeta: `salida_punto4`

## Conceptos de Spark utilizados

`textFile`, `map`, `filter`, `reduceByKey`, `join`, `union`, `persist`, `top`, `take`, `parallelize`, `saveAsTextFile` y variables `broadcast`.
