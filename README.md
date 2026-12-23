# CUN-AIRFLOW

Este proyecto es un **pipeline ETL** (Extracción, Transformación y Carga) automatizado con **Apache Airflow** y **Docker**. Su objetivo es extraer información desde la API de GitHub, cargarla de forma incremental en una base de datos **PostgreSQL** y generar reportes.

---

##  Arquitectura de datos (¿Cómo funciona?)

En palabras sencillas, los datos viajan así dentro del proyecto:

```text
  [1. GitHub API]
         │  (extrae repositorios y datos)
         ▼
  [2. Scripts Python: Extractor / Loader]
         │  (orquestados por el DAG de Airflow)
         ▼
  [3. Apache Airflow 3.4.1 (Docker)]
      ├── Scheduler / DAG Processor (programan las tareas)
      ├── Worker + Redis (ejecutan las tareas en cola)
      └── API Server / Interfaz Web (:8080)
         │
         ▼
  [4. PostgreSQL 16 (sql/schema.sql)]
         │  (almacena la información estructurada)
         ▼
  [5. Reporter / Google Drive (Opcional)]
```

---

##  Estructura principal del proyecto

- `airflow/docker-compose.yaml`: archivo principal que levanta Airflow, PostgreSQL, Redis y la interfaz web.
- `airflow/dags/git_ariflow_dag.py`: el **DAG** (el "mapa" que le dice a Airflow qué ejecutar y en qué orden).
- `airflow/plugins/`: módulos en Python con la lógica de extracción, carga, reporte y lectura de configuración.
- `config.json` y `airflow/plugins/config.json`: archivos con el apuntamiento a los repositorios que se van a consultar.
- `extractor.py` y `loader.py`: scripts base de extracción y carga.
- `sql/schema.sql`: código SQL que crea las tablas donde se guardan los datos.

---

## Requisitos previos

Antes de empezar, asegúrate de tener instalado en tu computador:
1. **Git** (para descargar el repositorio).
2. **Docker Desktop** (abierto y corriendo antes de ejecutar los comandos).


---

##  Paso a paso para ejecutarlo (Guía desde cero)

### Paso 1: Descargar (clonar) el repositorio
Abre una terminal (PowerShell, CMD o Bash) y ejecuta:

```bash

git clone git@github.com:bdiltorres/CUN-AIRFLOW.git
cd CUN-AIRFLOW

```

*(Si no usas llaves SSH, también puedes clonarlo por HTTPS desde la página del repositorio en GitHub).*

### Paso 2: Crear la red externa de Docker
El archivo `docker-compose.yaml` usa una red llamada `git_ariflow_net`. Si no la creas antes, Docker mostrará un error al iniciar. Ejecuta este comando una sola vez:

```bash

docker network create git_ariflow_net

```

### Paso 3: Crear el archivo de variables de entorno (`airflow/.env`)
Por seguridad, las claves y contraseñas **no se suben a GitHub**. Debes crear un archivo llamado `.env` dentro de la carpeta `airflow/` (`airflow/.env`) y pegar el siguiente contenido:

```dotenv
AIRFLOW_PROJ_DIR=.
AIRFLOW_UID=50000
FERNET_KEY=REEMPLAZA_CON_TU_CLAVE_FERNET
GITHUB_TOKEN=REEMPLAZA_CON_TU_TOKEN_DE_GITHUB_OPCIONAL
PG_USER=etl_user
PG_PASSWORD=etl_pass
DRIVE_OAUTH_TOKEN_PATH=/opt/airflow/config/token.json
```

**¿Qué significa cada línea?**

- `AIRFLOW_UID=50000`: usuario interno de Airflow dentro de Docker (no hace falta cambiarlo en Windows).
- `FERNET_KEY`: **obligatoria**. Es una llave de cifrado que pide Airflow para proteger conexiones. Puedes generar una rápida en Python ejecutando:
  ```bash
  python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
  ```
- `GITHUB_TOKEN`: *opcional*. Si lo dejas vacío o usas tu token personal de GitHub, sirve para que la API de GitHub no te bloquee por exceso de consultas.
- `PG_USER` y `PG_PASSWORD`: usuario y contraseña de la base de datos PostgreSQL de prueba local (`etl_user` / `etl_pass`).
- `DRIVE_OAUTH_TOKEN_PATH`: *opcional*. Ruta donde Airflow buscará el archivo `token.json` si deseas conectar Google Drive. Si no usas Drive, puedes dejar esa línea tal cual.

### Paso 4: Levantar todos los contenedores
Estando en la raíz del proyecto (`CUN-AIRFLOW`), ejecuta:

```bash
docker compose -f airflow/docker-compose.yaml up -d
```

- La primera vez tardará unos minutos mientras descarga las imágenes de Airflow (`3.4.1`), PostgreSQL (`16`) y Redis (`7.2`).
- Puedes revisar que todo esté encendido con:

  ```bash

  docker compose -f airflow/docker-compose.yaml ps

  ```
  Espera a que `airflow-init` aparezca como completado (`Exited (0)`) y que `airflow-apiserver` esté `healthy`.

### Paso 5: Entrar a Airflow y ejecutar el DAG
1. Abre tu navegador y ve a: **`http://localhost:8080`**
2. Inicia sesión con las credenciales por defecto de desarrollo local:
   - **Usuario:** `airflow`
   - **Contraseña:** `airflow`
3. Busca el DAG llamado **`git_ariflow_dag`**.
4. Actívalo



## ¿Cómo apagar el entorno?

Cuando termines de probarlo, apaga los contenedores con:

```bash

docker compose -f airflow/docker-compose.yaml down

```

---

Problemas comunes y solución rápida

- **Error: `network git_ariflow_net declared as external, but could not be found`**
  - Solución: Ejecuta `docker network create git_ariflow_net` (Paso 2) y vuelve a levantar Docker Compose.
- **No abre `http://localhost:8080`**
  - Solución: Espera 1 o 2 minutos a que `airflow-init` termine de crear la base de datos interna. Puedes ver qué está pasando con:
    ```bash
    docker compose -f airflow/docker-compose.yaml logs -f airflow-apiserver
    ```
- **Error relacionado con `token.json` o Google Drive**
  - Solución: El archivo `token.json` no se incluye en el repositorio por seguridad. Si vas a usar la integración con Google Drive, coloca tu propio `token.json` en `airflow/config/token.json`.