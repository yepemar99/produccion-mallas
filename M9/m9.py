import time
import sqlite3
import datetime
import struct
import threading
import uvicorn
import requests
import snap7
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

# --- CONFIGURACIÓN DE CONEXIÓN Y DIRECCIONES (ADAPTABLE) ---
PLC_CONFIG = {
    "ip": '192.168.1.188',    # IP del IBH Link / PLC
    "rack": 0,
    "slot": 2,               # 1 para S7-1200/1500, 2 para S7-300
    
    # Direcciones de Variables en el PLC
    "diametro": {"db": 10, "offset": 30},        # INT (dividido entre 10)
    "largo": {"db": 10, "offset": 32},           # INT
    "ancho": {"db": 10, "offset": 34},           # INT
    "transversales": {"db": 222, "offset": 8},   # INT
    "total_paquete": {"db": 222, "offset": 14},  # INT en formato BCD
    "distancia_at1": {"db": 81, "offset": 0},    # INT
    "distancia_at2": {"db": 81, "offset": 2},    # INT
    "longitudinales_mk": 60,                     # Marca (Merker) DWORD en posición 60
    "contador_z": 7                              # Número del Contador Z7 (ej: 7 para Z7)
}

TURNO_ID = 3              # Turno 3
MAQUINA_ID = 10           # Máquina 10
SQLITE_DB = "local_produccion.db"
LOG_FILE = "registro_produccion.log"
URL_SERVIDOR_NEXTJS = "http://IP_DEL_SERVIDOR_NEXTJS:3000/api/produccion" # Reemplaza con la IP y ruta de tu servidor Next.js

# --- CONFIGURACIÓN FASTAPI (API REST PARA ACTUALIZAR MALLAS) ---
app = FastAPI()

class MallaSchema(BaseModel):
    id: int
    codigo: str
    art_codigo: str = None
    designacion: str = None
    diametro: float
    longitudinales: int
    transversales: int
    ancho: int
    largo: int
    sl: float
    st: int
    unidades_por_paquete: int

@app.post("/api/mallas")
def sincronizar_malla(malla: MallaSchema):
    """Endpoint para que el servidor Next.js cree o actualice mallas en la tabla Mallas_Definicion_Local"""
    try:
        conn = sqlite3.connect(SQLITE_DB)
        cursor = conn.cursor()
        
        cursor.execute('''
            INSERT INTO Mallas_Definicion_Local 
            (id, codigo, art_codigo, designacion, diametro, longitudinales, transversales, ancho, largo, sl, st, unidades_por_paquete)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                codigo = excluded.codigo,
                art_codigo = excluded.art_codigo,
                designacion = excluded.designacion,
                diametro = excluded.diametro,
                longitudinales = excluded.longitudinales,
                transversales = excluded.transversales,
                ancho = excluded.ancho,
                largo = excluded.largo,
                sl = excluded.sl,
                st = excluded.st,
                unidades_por_paquete = excluded.unidades_por_paquete
        ''', (
            malla.id, malla.codigo, malla.art_codigo, malla.designacion, 
            malla.diametro, malla.longitudinales, malla.transversales, 
            malla.ancho, malla.largo, malla.sl, malla.st, malla.unidades_por_paquete
        ))
        
        conn.commit()
        conn.close()
        registrar_log(f"[API] Malla ID {malla.id} ({malla.codigo}) sincronizada correctamente desde el servidor.")
        return {"status": "success", "message": f"Malla {malla.codigo} sincronizada localmente"}
    except Exception as e:
        registrar_log(f"[ERROR API] Fallo al sincronizar malla: {e}")
        raise HTTPException(status_code=500, detail=str(e))

def iniciar_api():
    """Arranca FastAPI en segundo plano"""
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="warning")


# --- SISTEMA DE LOGS VISUALES ---

def registrar_log(mensaje):
    """Escribe un mensaje con fecha y hora colocándolo siempre en la primera línea del archivo."""
    fecha_hora = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    linea = f"[{fecha_hora}] {mensaje}\n"
    
    print(linea.strip()) # Muestra en consola
    
    try:
        contenido_previo = ""
        try:
            with open(LOG_FILE, "r", encoding="utf-8") as f:
                contenido_previo = f.read()
        except FileNotFoundError:
            pass
        
        with open(LOG_FILE, "w", encoding="utf-8") as f:
            f.write(linea + contenido_previo)
            
    except Exception as e:
        print(f"Error escribiendo en el log: {e}")

# --- FUNCIONES NATIVAS DE DESEMPAQUETADO ---

def parse_int(byte_array, offset):
    return struct.unpack_from('>h', byte_array, offset)[0]

def parse_dword(byte_array, offset):
    return struct.unpack_from('>I', byte_array, offset)[0]

def bcd_to_int(bcd_val):
    return ((bcd_val >> 12) & 0xF) * 1000 + \
           ((bcd_val >> 8) & 0xF) * 100 + \
           ((bcd_val >> 4) & 0xF) * 10 + \
           (bcd_val & 0xF)

def count_bits_in_dword(dword_val):
    return bin(dword_val).count('1')

def calcular_sl(largo, transversales, dist_at1, dist_at2):
    if transversales <= 1:
        return 0.0
    if dist_at1 == dist_at2:
        sl = (largo - ((transversales - 1) * dist_at2)) / 2.0
    else:
        sl = (largo - (((transversales - 3) * dist_at2) + (dist_at1 * 2))) / 2.0
    return sl

# --- GESTIÓN DE BASE DE DATOS SQLITE (CON AUTO-MIGRACIÓN) ---

def init_sqlite():
    conn = sqlite3.connect(SQLITE_DB)
    conn.execute("PRAGMA journal_mode=WAL;")
    cursor = conn.cursor()
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS cola_produccion (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            turno_id INTEGER,
            malla_id INTEGER,
            paquete INTEGER,
            lote TEXT,
            unidades INTEGER,
            sl REAL,
            st INTEGER,
            longitudinales INTEGER,
            transversales INTEGER,
            diametro REAL,
            observacion TEXT,
            ancho INTEGER,
            largo INTEGER,
            maquina_id INTEGER,
            creado TEXT,
            impreso INTEGER,
            sincronizado INTEGER DEFAULT 0
        )
    ''')
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS Mallas_Definicion_Local (
            id INTEGER PRIMARY KEY,
            codigo TEXT,
            art_codigo TEXT,
            designacion TEXT,
            diametro REAL,
            longitudinales INTEGER,
            transversales INTEGER,
            ancho INTEGER,
            largo INTEGER,
            sl REAL,
            st INTEGER,
            unidades_por_paquete INTEGER
        )
    ''')
    
    columnas_mallas = [
        ("diametro", "REAL"), ("longitudinales", "INTEGER"), ("transversales", "INTEGER"),
        ("ancho", "INTEGER"), ("largo", "INTEGER"), ("sl", "REAL"), ("st", "INTEGER"),
        ("unidades_por_paquete", "INTEGER"), ("art_codigo", "TEXT"), ("designacion", "TEXT")
    ]
    for col, tipo in columnas_mallas:
        try:
            cursor.execute(f"ALTER TABLE Mallas_Definicion_Local ADD COLUMN {col} {tipo}")
        except sqlite3.OperationalError:
            pass

    conn.commit()
    conn.close()

def resolver_malla_id_local(cursor, ancho, largo, diametro, transversales, longitudinales, sl):
    cursor.execute('''
        SELECT id FROM Mallas_Definicion_Local 
        WHERE ancho = ? AND largo = ? AND diametro = ? AND transversales = ? AND longitudinales = ? AND ABS(sl - ?) < 0.1
    ''', (ancho, largo, diametro, transversales, longitudinales, sl))
    
    rows = cursor.fetchall()
    
    if len(rows) == 1:
        return rows[0][0]
    elif len(rows) > 1:
        registrar_log(f"[ADVERTENCIA] Conflicto: Se encontraron {len(rows)} mallas con Ancho={ancho}, Largo={largo}, Diámetro={diametro}, Transv={transversales}, Long={longitudinales}, SL={sl}. Malla ID = 0.")
        return 0
    else:
        return 0

def limpiar_registros_antiguos():
    try:
        sqlite_conn = sqlite3.connect(SQLITE_DB)
        sqlite_cursor = sqlite_conn.cursor()
        
        ahora = datetime.datetime.now()
        
        # 1. Eliminar registros SINCRONIZADOS con más de 3 días de antigüedad
        fecha_limite_sincronizados = (ahora - datetime.timedelta(days=3)).strftime("%Y-%m-%d %H:%M:%S")
        sqlite_cursor.execute('DELETE FROM cola_produccion WHERE sincronizado = 1 AND creado <= ?', (fecha_limite_sincronizados,))
        filas_sincronizadas = sqlite_cursor.rowcount
        
        # 2. Eliminar registros NO SINCRONIZADOS con más de 30 días de antigüedad
        fecha_limite_pendientes = (ahora - datetime.timedelta(days=30)).strftime("%Y-%m-%d %H:%M:%S")
        sqlite_cursor.execute('DELETE FROM cola_produccion WHERE sincronizado = 0 AND creado <= ?', (fecha_limite_pendientes,))
        filas_pendientes = sqlite_cursor.rowcount
        
        sqlite_conn.commit()
        sqlite_conn.close()
        
        if filas_sincronizadas > 0 or filas_pendientes > 0:
            registrar_log(f"[MANTENIMIENTO] Limpieza realizada: {filas_sincronizadas} registros sincronizados (>3 días) y {filas_pendientes} pendientes (>30 días) eliminados.")
            
    except Exception as e:
        registrar_log(f"[ERROR MANTENIMIENTO] {e}")

# --- SINCRONIZACIÓN EN LOTE (ENVÍO AL SERVIDOR NEXT.JS) ---

def sincronizar_cola_pendientes():
    """Busca todos los registros no sincronizados en la BD local y los envía en orden al servidor"""
    try:
        sqlite_conn = sqlite3.connect(SQLITE_DB)
        sqlite_conn.row_factory = sqlite3.Row
        sqlite_cursor = sqlite_conn.cursor()
        
        sqlite_cursor.execute("SELECT * FROM cola_produccion WHERE sincronizado = 0 ORDER BY id ASC")
        pendientes = sqlite_cursor.fetchall()
        sqlite_conn.close()

        if not pendientes:
            return

        registrar_log(f"[SINCRONIZACIÓN] Intentando sincronizar {len(pendientes)} paquete(s) pendiente(s) con el servidor...")

        for row in pendientes:
            payload = {
                "turno_id": row["turno_id"],
                "malla_id": row["malla_id"],
                "paquete": row["paquete"],
                "lote": row["lote"],
                "unidades": row["unidades"],
                "sl": row["sl"],
                "st": row["st"],
                "longitudinales": row["longitudinales"],
                "transversales": row["transversales"],
                "diametro": row["diametro"],
                "ancho": row["ancho"],
                "largo": row["largo"],
                "maquina_id": row["maquina_id"],
                "creado": row["creado"]
            }

            try:
                response = requests.post(URL_SERVIDOR_NEXTJS, json=payload, timeout=5)
                if response.status_code == 200:
                    s_conn = sqlite3.connect(SQLITE_DB)
                    s_conn.execute("UPDATE cola_produccion SET sincronizado = 1 WHERE id = ?", (row["id"],))
                    s_conn.commit()
                    s_conn.close()
                    registrar_log(f"[SERVIDOR] Paquete ID local {row['id']} (Nº {row['paquete']}) sincronizado con éxito.")
                else:
                    registrar_log(f"[SERVIDOR] Servidor rechazó el paquete ID {row['id']}. HTTP: {response.status_code}")
                    break # Detenemos el envío en lote si hay error en el servidor
            except requests.exceptions.RequestException:
                registrar_log(f"[SERVIDOR] Red no disponible durante la sincronización. Los restantes quedan pendientes.")
                break # Detenemos si se cae la red

    except Exception as e:
        registrar_log(f"[ERROR SINCRONIZACIÓN] {e}")

# --- LECTURA SEGURA DEL PLC ---

def leer_datos_plc(plc):
    cfg = PLC_CONFIG
    
    # 1. Leer DB 10 (Dimensiones)
    data_dims = plc.db_read(10, 30, 6)
    diametro = parse_int(data_dims, 0) / 10.0
    largo = parse_int(data_dims, 2)
    ancho = parse_int(data_dims, 4)

    # 2. Leer DB 222 (Transversales y Total Paquete)
    data_db222 = plc.db_read(222, 8, 8)
    transversales = parse_int(data_db222, 0)
    total_paquete = bcd_to_int(parse_int(data_db222, 6))

    # 3. Leer DB 81 (Distancias)
    data_db81 = plc.db_read(81, 0, 4)
    distancia_at1 = parse_int(data_db81, 0)
    distancia_at2 = parse_int(data_db81, 2)

    # 4. Leer Marcas de longitudinales usando mb_read
    data_mk = plc.mb_read(cfg["longitudinales_mk"], 4)
    longitudinales = count_bits_in_dword(parse_dword(data_mk, 0))

    # 5. Lectura robusta del contador Z7
    unidades = 0
    try:
        data_ct = plc.read_area(28, 0, cfg["contador_z"], 2)
        byte_data = bytes(data_ct)
        if len(byte_data) >= 2:
            valor_crudo = struct.unpack_from('>h', byte_data, 0)[0]
            unidades = bcd_to_int(valor_crudo)
    except Exception:
        pass

    if unidades == 0:
        try:
            data_ct = plc.db_read(222, 12, 2)
            unidades = bcd_to_int(parse_int(data_ct, 0))
        except Exception:
            pass

    st = 0
    sl = calcular_sl(largo, transversales, distancia_at1, distancia_at2)

    lote_actual = datetime.datetime.now().strftime("M09%d%m%yL")

    return {
        "ancho": ancho, "largo": largo, "transversales": transversales,
        "longitudinales": longitudinales, "diametro": diametro, "sl": sl,
        "st": st, "total_paquete": total_paquete, "unidades": unidades,
        "lote": lote_actual, "observacion": None
    }

# --- BUCLE PRINCIPAL ---

def main():
    init_sqlite()
    
    # Iniciar la API REST de FastAPI en un hilo en segundo plano
    hilo_api = threading.Thread(target=iniciar_api, daemon=True)
    hilo_api.start()
    registrar_log("--- API REST Local para sincronización de mallas iniciada en el puerto 8000 ---")

    plc = snap7.client.Client()
    
    ultimo_unidades = 0
    valores_previos_dimensiones = {
        "ancho": None, "largo": None, "transversales": None, 
        "longitudinales": None, "diametro": None, "sl": None
    }
    malla_id_cache = 0
    ultima_hora_revision = -1

    registrar_log("--- INICIO DEL SERVICIO DE CAPTURA DE PRODUCCIÓN ---")

    while True:
        try:
            hora_actual = datetime.datetime.now().hour
            if hora_actual != ultima_hora_revision:
                limpiar_registros_antiguos()
                ultima_hora_revision = hora_actual

            if not plc.get_connected():
                registrar_log(f"Intentando conectar con el PLC en {PLC_CONFIG['ip']}...")
                try:
                    plc.connect(PLC_CONFIG["ip"], PLC_CONFIG["rack"], PLC_CONFIG["slot"])
                    registrar_log("¡[ÉXITO] Comunicación establecida con el PLC!")
                except Exception as conn_error:
                    registrar_log(f"[ALERTA] Sin conexión con el PLC: {conn_error}")
                    time.sleep(5)
                    continue

            datos = leer_datos_plc(plc)
            
            sl_actual = datos["sl"]
            sl_previo = valores_previos_dimensiones["sl"]
            
            es_cambio_por_ahorro = False
            if sl_previo is not None and sl_previo != 0 and sl_actual != 0:
                if abs(sl_actual - (sl_previo * 2)) < 0.1 or abs(sl_actual - (sl_previo / 2)) < 0.1:
                    es_cambio_por_ahorro = True

            dimensiones_actuales = {
                "ancho": datos["ancho"], 
                "largo": datos["largo"],
                "transversales": datos["transversales"], 
                "longitudinales": datos["longitudinales"],
                "diametro": datos["diametro"],
                "sl": sl_previo if es_cambio_por_ahorro else sl_actual
            }
            
            if dimensiones_actuales != valores_previos_dimensiones:
                sqlite_conn = sqlite3.connect(SQLITE_DB)
                sqlite_cursor = sqlite_conn.cursor()
                malla_id_cache = resolver_malla_id_local(
                    sqlite_cursor, 
                    datos["ancho"], 
                    datos["largo"], 
                    datos["diametro"], 
                    datos["transversales"], 
                    datos["longitudinales"], 
                    datos["sl"]
                )
                sqlite_conn.close()
                
                valores_previos_dimensiones = dimensiones_actuales.copy()
                registrar_log(f"Dimensiones actualizadas -> Ancho: {datos['ancho']}, Largo: {datos['largo']}, Diámetro: {datos['diametro']}, Transv: {datos['transversales']}, Long: {datos['longitudinales']}, SL: {datos['sl']} | Malla ID resuelto: {malla_id_cache}")

            print(f"[ESTADO] Unidades (Contador Z7): {datos['unidades']} / Total Paquete: {datos['total_paquete']} | Medidas [An: {datos['ancho']}, La: {datos['largo']}, Diam: {datos['diametro']}, Trans: {datos['transversales']}, Long: {datos['longitudinales']}, SL: {datos['sl']}] | Malla ID: {malla_id_cache}", end="\r")

            if datos["total_paquete"] > 0 and datos["unidades"] >= datos["total_paquete"] and ultimo_unidades < datos["total_paquete"]:
                fecha_actual = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                fecha_hoy = datetime.datetime.now().strftime("%Y-%m-%d")
                
                sqlite_conn = sqlite3.connect(SQLITE_DB)
                sqlite_cursor = sqlite_conn.cursor()

                # --- CÁLCULO DEL NÚMERO DE PAQUETE DIARIO ---
                sqlite_cursor.execute("SELECT paquete, creado FROM cola_produccion ORDER BY id DESC LIMIT 1")
                row = sqlite_cursor.fetchone()

                if row:
                    ultimo_paquete_db, fecha_creado_db = row[0], row[1]
                    if fecha_creado_db.split(" ")[0] == fecha_hoy:
                        paquete_diario = ultimo_paquete_db + 1
                    else:
                        paquete_diario = 1
                else:
                    paquete_diario = 1

                # Guardar en base de datos local (con sincronizado = 0 por defecto)
                sqlite_cursor.execute('''
                    INSERT INTO cola_produccion 
                    (turno_id, malla_id, paquete, lote, unidades, sl, st, longitudinales, transversales, diametro, observacion, ancho, largo, maquina_id, creado, impreso, sincronizado)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
                ''', (
                    TURNO_ID, malla_id_cache, paquete_diario, datos["lote"], 
                    datos["total_paquete"], datos["sl"], datos["st"], datos["longitudinales"], 
                    datos["transversales"], datos["diametro"], datos["observacion"], 
                    datos["ancho"], datos["largo"], MAQUINA_ID, fecha_actual, 0
                ))
                
                sqlite_conn.commit()
                sqlite_conn.close()
                
                registrar_log(f"\n¡PAQUETE COMPLETADO Y REGISTRADO LOCALMENTE! Paquete Nº: {paquete_diario} | Unidades: {datos['unidades']} | Malla ID: {malla_id_cache}")

                # --- DISPARAR SINCRONIZACIÓN EN LOTE CON EL SERVIDOR ---
                sincronizar_cola_pendientes()

            ultimo_unidades = datos["unidades"]

        except Exception as e:
            registrar_log(f"\n[ERROR] Fallo en lectura o comunicación: {e}")
            try:
                plc.disconnect()
            except:
                pass
            time.sleep(5)
        
        time.sleep(1)

if __name__ == "__main__":
    main()