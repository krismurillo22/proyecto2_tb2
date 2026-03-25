import json
import os
import time
from collections import deque
from contextlib import contextmanager
from datetime import datetime

import psycopg2
from flask import Flask, jsonify, render_template_string
from psycopg2 import sql
from psycopg2.extras import Json, RealDictCursor

app = Flask(__name__)

STATUS = {
    "initialized": False,
    "last_init": None,
    "last_sync_in": None,
    "last_sync_out": None,
    "last_error": None,
}
LOGS = deque(maxlen=300)

with open("mapping.json", "r", encoding="utf-8") as f:
    MAPPING = json.load(f)

IN_TABLES = MAPPING["in_tables"]
OUT_TABLES = MAPPING["out_tables"]
TABLE_MAP = MAPPING.get("table_map", {})
COLUMN_MAP = MAPPING.get("column_map", {})

MASTER_CFG = {
    "host": os.getenv("MASTER_HOST", "master_postgres"),
    "port": int(os.getenv("MASTER_PORT", "5432")),
    "dbname": os.getenv("MASTER_DB", "pagila"),
    "user": os.getenv("MASTER_USER", "postgres"),
    "password": os.getenv("MASTER_PASSWORD", "postgres"),
}

SLAVE_BOOT_CFG = {
    "host": os.getenv("SLAVE_HOST", "slave_cockroach"),
    "port": int(os.getenv("SLAVE_PORT", "26257")),
    "dbname": os.getenv("SLAVE_BOOTSTRAP_DB", "defaultdb"),
    "user": os.getenv("SLAVE_USER", "root"),
    "password": os.getenv("SLAVE_PASSWORD", ""),
    "sslmode": "disable",
}

SLAVE_CFG = {
    "host": os.getenv("SLAVE_HOST", "slave_cockroach"),
    "port": int(os.getenv("SLAVE_PORT", "26257")),
    "dbname": os.getenv("SLAVE_DB", "pagila_slave"),
    "user": os.getenv("SLAVE_USER", "root"),
    "password": os.getenv("SLAVE_PASSWORD", ""),
    "sslmode": "disable",
}

DASHBOARD_HTML = """
<!doctype html>
<html lang="es">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Synchronizer Dashboard</title>
  <style>
    body { font-family: Arial, sans-serif; background:#0f172a; color:#e2e8f0; margin:0; padding:24px; }
    .wrap { max-width:1100px; margin:auto; }
    .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(240px,1fr)); gap:16px; }
    .card { background:#111827; border:1px solid #334155; border-radius:16px; padding:18px; }
    h1,h2 { margin-top:0; }
    button { background:#2563eb; color:white; border:none; border-radius:10px; padding:12px 16px; margin-right:10px; cursor:pointer; font-weight:bold; }
    button:hover { opacity:.92; }
    .warn { color:#fca5a5; }
    pre { background:#020617; padding:14px; border-radius:12px; overflow:auto; white-space:pre-wrap; }
    .pill { display:inline-block; padding:6px 10px; border-radius:999px; background:#1e293b; margin:4px 6px 0 0; }
  </style>
</head>
<body>
<div class="wrap">
  <h1>Dashboard de Sincronización</h1>
    <div class="card" style="margin-bottom:16px;">
    <button onclick="callApi('/api/sync/in')">Ejecutar Sync-IN</button>
    <button onclick="callApi('/api/sync/out')">Ejecutar Sync-OUT</button>
    </div>

  <div class="grid">
    <div class="card"><h2>Estado</h2><div id="status"></div></div>
    <div class="card"><h2>Tablas IN</h2><div id="inTables"></div></div>
    <div class="card"><h2>Tablas OUT</h2><div id="outTables"></div></div>
  </div>

  <div class="card" style="margin-top:16px;">
    <h2>Log</h2>
    <pre id="logs">Cargando...</pre>
  </div>
</div>
<script>
async function refresh() {
  const res = await fetch('/api/status');
  const data = await res.json();
  document.getElementById('status').innerHTML = `
    <p><b>Inicializado:</b> ${data.status.initialized}</p>
    <p><b>Último init:</b> ${data.status.last_init || '-'}</p>
    <p><b>Último Sync-IN:</b> ${data.status.last_sync_in || '-'}</p>
    <p><b>Último Sync-OUT:</b> ${data.status.last_sync_out || '-'}</p>
    <p class="warn"><b>Último error:</b> ${data.status.last_error || '-'}</p>`;
  document.getElementById('inTables').innerHTML = data.in_tables.map(t => `<span class="pill">${t}</span>`).join('');
  document.getElementById('outTables').innerHTML = data.out_tables.map(t => `<span class="pill">${t}</span>`).join('');
  document.getElementById('logs').textContent = data.logs.join('\\n') || 'Sin eventos todavía';
}
async function callApi(url) {
  const res = await fetch(url, {method:'POST'});
  const data = await res.json();
  alert(data.message);
  refresh();
}
refresh();
setInterval(refresh, 4000);
</script>
</body>
</html>
"""


def log(msg):
    stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    LOGS.appendleft(f"[{stamp}] {msg}")


@contextmanager
def master_conn():
    conn = psycopg2.connect(**MASTER_CFG)
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def slave_boot_conn():
    conn = psycopg2.connect(**SLAVE_BOOT_CFG)
    conn.autocommit = True
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def slave_conn():
    conn = psycopg2.connect(**SLAVE_CFG)
    try:
        yield conn
    finally:
        conn.close()


def wait_for_databases(max_attempts=30, delay=2):
    for i in range(max_attempts):
        try:
            with master_conn() as mconn:
                with mconn.cursor() as cur:
                    cur.execute("SELECT 1")
            with slave_boot_conn() as sconn:
                with sconn.cursor() as cur:
                    cur.execute("SELECT 1")
            log("Conexión a PostgreSQL y CockroachDB lista.")
            return
        except Exception as e:
            log(f"Esperando bases de datos... intento {i+1}/{max_attempts}: {e}")
            time.sleep(delay)
    raise RuntimeError("No se pudo conectar a las bases de datos.")


def ensure_slave_database():
    dbname = SLAVE_CFG["dbname"]
    with slave_boot_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"CREATE DATABASE IF NOT EXISTS {dbname}")
    log(f"Base de datos slave '{dbname}' lista en CockroachDB.")


def pg_to_crdb_type(data_type, udt_name, length, precision, scale):
    if data_type in ("smallint", "integer", "bigint"):
        return "INT8"
    if data_type in ("boolean",):
        return "BOOL"
    if data_type in ("numeric", "decimal"):
        if precision:
            return f"DECIMAL({precision},{scale or 0})"
        return "DECIMAL"
    if data_type in ("real", "double precision"):
        return "FLOAT8"
    if data_type in ("character varying", "character", "text"):
        return "STRING"
    if "timestamp" in data_type:
        return "TIMESTAMP"
    if data_type == "date":
        return "DATE"
    if data_type == "bytea":
        return "BYTES"
    if udt_name in ("json", "jsonb"):
        return "JSONB"
    return "STRING"


def get_columns(conn, table_name):
    query = """
        SELECT column_name, data_type, udt_name, character_maximum_length,
               numeric_precision, numeric_scale, is_nullable
        FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = %s
        ORDER BY ordinal_position
    """
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query, (table_name,))
        return cur.fetchall()


def get_primary_keys(conn, table_name):
    query = """
        SELECT a.attname AS column_name
        FROM pg_index i
        INNER JOIN pg_attribute a
            ON a.attrelid = i.indrelid
           AND a.attnum = ANY(i.indkey)
        INNER JOIN pg_class c
            ON c.oid = i.indrelid
        INNER JOIN pg_namespace n
            ON n.oid = c.relnamespace
        WHERE i.indisprimary = true
          AND n.nspname = 'public'
          AND c.relname = %s
        ORDER BY array_position(i.indkey, a.attnum)
    """
    with conn.cursor() as cur:
        cur.execute(query, (table_name,))
        return [row[0] for row in cur.fetchall()]


def create_slave_table_from_master(table_name):
    with master_conn() as mconn, slave_conn() as sconn:
        columns = get_columns(mconn, table_name)
        if not columns:
            raise RuntimeError(f"La tabla {table_name} no existe en PostgreSQL.")
        pks = get_primary_keys(mconn, table_name)
        col_defs = []
        for c in columns:
            cr_type = pg_to_crdb_type(
                c["data_type"], c["udt_name"], c["character_maximum_length"],
                c["numeric_precision"], c["numeric_scale"]
            )
            nullable = "NOT NULL" if c["is_nullable"] == "NO" else "NULL"
            col_defs.append(f'{c["column_name"]} {cr_type} {nullable}')
        pk_sql = f", PRIMARY KEY ({', '.join(pks)})" if pks else ""
        ddl = f'CREATE TABLE IF NOT EXISTS public.{table_name} ({", ".join(col_defs)}{pk_sql})'
        with sconn.cursor() as cur:
            cur.execute(ddl)
        sconn.commit()
        log(f"Tabla slave lista: {table_name}")


def create_log_structures(table_name):
    fn_name = f"log_{table_name}_changes"
    trg_name = f"trg_{table_name}_log"
    log_table = f"{table_name}_log"
    create_log_sql = f"""
        CREATE TABLE IF NOT EXISTS public.{log_table} (
            log_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            operation STRING NOT NULL,
            changed_at TIMESTAMP NOT NULL DEFAULT current_timestamp(),
            old_data JSONB,
            new_data JSONB,
            synced BOOL NOT NULL DEFAULT false
        )
    """
    create_fn_sql = f"""
        CREATE OR REPLACE FUNCTION {fn_name}()
        RETURNS TRIGGER AS $$
        BEGIN
            IF TG_OP = 'INSERT' THEN
                INSERT INTO public.{log_table}(operation, old_data, new_data)
                VALUES ('INSERT', NULL, row_to_json(NEW));
                RETURN NEW;
            ELSIF TG_OP = 'UPDATE' THEN
                INSERT INTO public.{log_table}(operation, old_data, new_data)
                VALUES ('UPDATE', row_to_json(OLD), row_to_json(NEW));
                RETURN NEW;
            ELSIF TG_OP = 'DELETE' THEN
                INSERT INTO public.{log_table}(operation, old_data, new_data)
                VALUES ('DELETE', row_to_json(OLD), NULL);
                RETURN OLD;
            END IF;
            RETURN NULL;
        END;
        $$ LANGUAGE PLpgSQL;
    """
    create_trigger_sql = f"""
        CREATE TRIGGER {trg_name}
        AFTER INSERT OR UPDATE OR DELETE ON public.{table_name}
        FOR EACH ROW
        EXECUTE FUNCTION {fn_name}()
    """
    with slave_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(create_log_sql)
            cur.execute(create_fn_sql)
            try:
                cur.execute(create_trigger_sql)
            except Exception as e:
                if "already exists" not in str(e).lower():
                    raise
        conn.commit()
    log(f"Shadow table y trigger listos para {table_name}")


def remap_columns(table_name, row_dict):
    table_cols = COLUMN_MAP.get(table_name, {})
    if not table_cols:
        return row_dict
    out = {}
    for slave_col, value in row_dict.items():
        out[table_cols.get(slave_col, slave_col)] = value
    return out


def upsert_rows_to_slave(table_name, rows, columns, pks):
    if not rows:
        return 0
    target_table = TABLE_MAP.get(table_name, table_name)
    insert_cols = sql.SQL(", ").join(map(sql.Identifier, columns))
    pk_ids = list(map(sql.Identifier, pks))
    updates = [
        sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c), sql.Identifier(c))
        for c in columns if c not in pks
    ]
    query = sql.SQL("INSERT INTO public.{table} ({cols}) VALUES ({vals}) ON CONFLICT ({pks}) DO UPDATE SET {updates}").format(
        table=sql.Identifier(target_table),
        cols=insert_cols,
        vals=sql.SQL(", ").join(sql.Placeholder() * len(columns)),
        pks=sql.SQL(", ").join(pk_ids),
        updates=sql.SQL(", ").join(updates) if updates else sql.SQL(", ").join([
            sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(pks[0]), sql.Identifier(pks[0]))
        ]),
    )
    count = 0
    with slave_conn() as conn:
        with conn.cursor() as cur:
            for row in rows:
                cur.execute(query, [row[c] for c in columns])
                count += 1
        conn.commit()
    return count


def fetch_all_master_rows(table_name):
    with master_conn() as conn:
        pks = get_primary_keys(conn, table_name)
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql.SQL("SELECT * FROM public.{} ORDER BY {}")
                        .format(sql.Identifier(table_name), sql.SQL(", ").join(map(sql.Identifier, pks))))
            rows = cur.fetchall()
            columns = [d.name for d in cur.description]
    return rows, columns, pks


def sync_in():
    total = 0
    for table in IN_TABLES:
        rows, columns, pks = fetch_all_master_rows(table)
        total += upsert_rows_to_slave(table, rows, columns, pks)
        log(f"Sync-IN {table}: {len(rows)} filas procesadas.")
    STATUS["last_sync_in"] = datetime.now().isoformat(sep=" ", timespec="seconds")
    return total


def get_log_rows(table_name):
    log_table = f"{table_name}_log"
    with slave_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql.SQL("SELECT * FROM public.{} WHERE synced = false ORDER BY changed_at, log_id")
                        .format(sql.Identifier(log_table)))
            return cur.fetchall()


def delete_log_rows(table_name):
    log_table = f"{table_name}_log"
    with slave_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("TRUNCATE TABLE public.{}")
                        .format(sql.Identifier(log_table)))
        conn.commit()


def apply_out_change_to_master(table_name, entry):
    target_table = TABLE_MAP.get(table_name, table_name)
    operation = entry["operation"]
    payload = entry["new_data"] if operation in ("INSERT", "UPDATE") else entry["old_data"]
    payload = remap_columns(table_name, payload or {})

    with master_conn() as conn:
        pks = get_primary_keys(conn, target_table)
        with conn.cursor() as cur:
            if operation == "DELETE":
                where_clause = sql.SQL(" AND ").join([
                    sql.SQL("{} = %s").format(sql.Identifier(pk)) for pk in pks
                ])
                cur.execute(
                    sql.SQL("DELETE FROM public.{} WHERE {}")
                    .format(sql.Identifier(target_table), where_clause),
                    [payload[pk] for pk in pks],
                )
            else:
                columns = list(payload.keys())
                updates = [c for c in columns if c not in pks]
                query = sql.SQL("INSERT INTO public.{table} ({cols}) VALUES ({vals}) ON CONFLICT ({pks}) DO UPDATE SET {updates}").format(
                    table=sql.Identifier(target_table),
                    cols=sql.SQL(", ").join(map(sql.Identifier, columns)),
                    vals=sql.SQL(", ").join(sql.Placeholder() * len(columns)),
                    pks=sql.SQL(", ").join(map(sql.Identifier, pks)),
                    updates=sql.SQL(", ").join([
                        sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c), sql.Identifier(c)) for c in updates
                    ]) if updates else sql.SQL(f"{pks[0]} = EXCLUDED.{pks[0]}")
                )
                cur.execute(query, [payload[c] for c in columns])
        conn.commit()


def sync_out():
    total = 0
    for table in OUT_TABLES:
        rows = get_log_rows(table)
        for row in rows:
            apply_out_change_to_master(table, row)
            total += 1
        delete_log_rows(table)
        log(f"Sync-OUT {table}: {len(rows)} cambios enviados al master.")
    STATUS["last_sync_out"] = datetime.now().isoformat(sep=" ", timespec="seconds")
    return total


def initialize_everything():
    wait_for_databases()
    ensure_slave_database()
    for table in IN_TABLES + OUT_TABLES:
        create_slave_table_from_master(table)
    for table in OUT_TABLES:
        create_log_structures(table)
    STATUS["initialized"] = True
    STATUS["last_init"] = datetime.now().isoformat(sep=" ", timespec="seconds")
    log("Inicialización completa del proyecto.")


@app.route("/")
def index():
    return render_template_string(DASHBOARD_HTML)


@app.route("/api/status")
def api_status():
    return jsonify({
        "status": STATUS,
        "in_tables": IN_TABLES,
        "out_tables": OUT_TABLES,
        "logs": list(LOGS),
    })


@app.route("/api/init", methods=["POST"])
def api_init():
    try:
        initialize_everything()
        return jsonify({"ok": True, "message": "Slave preparado correctamente."})
    except Exception as e:
        STATUS["last_error"] = str(e)
        log(f"ERROR init: {e}")
        return jsonify({"ok": False, "message": f"Error al inicializar: {e}"}), 500


@app.route("/api/sync/in", methods=["POST"])
def api_sync_in():
    try:
        total = sync_in()
        return jsonify({"ok": True, "message": f"Sync-IN completado. Filas procesadas: {total}"})
    except Exception as e:
        STATUS["last_error"] = str(e)
        log(f"ERROR Sync-IN: {e}")
        return jsonify({"ok": False, "message": f"Error en Sync-IN: {e}"}), 500


@app.route("/api/sync/out", methods=["POST"])
def api_sync_out():
    try:
        total = sync_out()
        return jsonify({"ok": True, "message": f"Sync-OUT completado. Cambios enviados: {total}"})
    except Exception as e:
        STATUS["last_error"] = str(e)
        log(f"ERROR Sync-OUT: {e}")
        return jsonify({"ok": False, "message": f"Error en Sync-OUT: {e}"}), 500


if __name__ == "__main__":
    log("Aplicación iniciando...")
    app.run(host="0.0.0.0", port=int(os.getenv("APP_PORT", "5000")), debug=False)
