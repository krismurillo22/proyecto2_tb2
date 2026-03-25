# Synchronizer PostgreSQL ↔ CockroachDB

Sistema de sincronización bidireccional entre dos bases de datos relacionales, desarrollado como proyecto académico para la asignatura de Teoría de Bases de Datos II.

| Rol | Motor |
|-----|-------|
| **MASTER** | PostgreSQL |
| **SLAVE** | CockroachDB |

---

## Objetivo

Simular un entorno donde una base de datos principal (**MASTER**) mantiene la información original y una base secundaria (**SLAVE**) recibe datos y también puede generar cambios que luego se envían de regreso al master.

---

## Arquitectura

```
PostgreSQL  ──── Sync-IN ────▶  CockroachDB
PostgreSQL  ◀─── Sync-OUT ───  CockroachDB
                                    │
                               Trigger → Tabla _log
```

### Sync-IN
Sincroniza información desde **PostgreSQL → CockroachDB**.

- Copia datos del master al slave
- Inserta o actualiza registros
- Evita duplicados usando claves primarias

### Sync-OUT
Sincroniza información desde **CockroachDB → PostgreSQL**.

- Detecta cambios en tablas del slave mediante triggers
- Registra esos cambios en tablas `_log`
- Envía los cambios registrados al master

---

## Tecnologías

- **Python** — lógica de sincronización
- **Flask** — servidor web y dashboard
- **PostgreSQL** — base de datos master
- **CockroachDB** — base de datos slave
- **Docker / Docker Compose** — orquestación de contenedores

---

## Estructura del Proyecto

```
proyecto2_tb2/
│
├── app.py                 # Backend: sincronización, tablas, logs y triggers
├── docker-compose.yml     # Definición de servicios
├── Dockerfile             # Imagen de la aplicación Flask
├── requirements.txt       # Dependencias de Python
└── mapping.json           # Configuración de tablas IN y OUT
```

---

## Instalación y Ejecución

### 1. Levantar los contenedores

```bash
docker compose up --build
```

Esto levanta tres servicios:
- PostgreSQL (master)
- CockroachDB (slave)
- Aplicación Flask

### 2. Cargar datos en PostgreSQL (Pagila)

Copiar los archivos SQL al contenedor:

```bash
docker cp .\pagila-schema.sql master_postgres:/pagila-schema.sql
docker cp .\pagila-data.sql master_postgres:/pagila-data.sql
```

Acceder a la consola de PostgreSQL:

```bash
docker exec -it master_postgres psql -U postgres -d pagila
```

Ejecutar los scripts:

```sql
\i /pagila-schema.sql
\i /pagila-data.sql
```

### 3. Acceder al Dashboard

```
http://localhost:5000
```

Desde el dashboard se pueden ejecutar las operaciones de **Sync-IN**, **Sync-OUT**.

---

## Cómo Probar el Sistema

### Probar Sync-IN

1. Ejecutar **Sync-IN** desde el dashboard.
2. Verificar en CockroachDB:

```sql
SELECT COUNT(*) FROM public.actor;
SELECT COUNT(*) FROM public.film;
SELECT COUNT(*) FROM public.category;
```

### Probar Sync-OUT

1. Insertar un registro en CockroachDB:

```sql
INSERT INTO public.customer (
    customer_id,
    store_id,
    first_name,
    last_name,
    email,
    address_id,
    activebool,
    create_date
)
VALUES (
    2222,
    1,
    'Test',
    'test',
    'test@test.com',
    1,
    true,
    current_timestamp
);
```

2. Verificar el log:

```sql
SELECT * FROM public.customer_log;
```

3. Ejecutar **Sync-OUT** desde el dashboard.

4. Verificar en PostgreSQL:

```sql
SELECT * FROM public.customer WHERE customer_id = 9999;
```

---

## Autor

Kristian Murillo
Proyecto académico -- Teoría de Base de Datos II