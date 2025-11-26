# Este es el primer cmonetario
import socket
import threading
import logging
import json
import time
import queue
import sys
import os
import atexit

# --- New
# --- Importar el conector de base de datos
import psycopg2
from psycopg2 import pool
from psycopg2.extras import Json
from datetime import datetime 

# --- Global Configuration ---

NODES = {
    'node0': ('192.168.108.129', 9001),
    'node1': ('192.168.108.131', 9002),
    'node2': ('192.168.108.132', 9003),
    'node3': ('192.168.108.133', 9004)
}

# --- Lógica de Líder/Maestro
NODO_MAESTRO = 'node0' 
SOY_EL_MAESTRO = False   

# --- Variables para Elección y Detección de Fallos ---
NODO_MAESTRO_LOCK = threading.Lock() 
TIMEOUT_DETECCION = 5 
TIEMPO_HEARTBEAT = 3 
TIMEOUT_PING = 2.0 # Aumentamos a 2s. Darle más tiempo al socket para establecerse.

# --- Configuración de la Base de Datos
DB_CONFIG = {
    'dbname': 'hospital_db',
    'user': 'hospital_admin',
    'password': 'admin', # <-- ¡ASEGÚRATE DE QUE ESTO SEA CORRECTO!
    'host': 'localhost',
    'port': '5432'
}

# --- Pool de Conexiones de Base de Datos
try:
    db_pool = psycopg2.pool.SimpleConnectionPool(1, 5, **DB_CONFIG)
except psycopg2.OperationalError as e:
    print(f"Error fatal: No se pudo conectar a la base de datos PostgreSQL: {e}")
    sys.exit(1)

# --- Globals de Middleware ---
MY_NODE_ID = ''
PORT = 0
HOST = '' 
BUFFER_SIZE = 4096
message_queue = queue.Queue()

# --- Función de limpieza
@atexit.register
def cleanup():
    if db_pool:
        db_pool.closeall()
    print("\nPool de conexiones cerrado. Adiós.")


# ==============================================================================
#                       FUNCIONES DE LÓGICA DE ELECCIÓN
# ==============================================================================
# Definidas primero porque send_message y handle_connection las necesitan

def get_current_master():
    """Función segura para leer el ID del maestro."""
    with NODO_MAESTRO_LOCK:
        return NODO_MAESTRO

def set_master(new_master_id):
    global NODO_MAESTRO, SOY_EL_MAESTRO
    with NODO_MAESTRO_LOCK:
        if NODO_MAESTRO != new_master_id:
            NODO_MAESTRO = new_master_id
            if new_master_id == MY_NODE_ID:
                SOY_EL_MAESTRO = True
                message_queue.put(f"*** ROL CAMBIADO *** ¡YO ({MY_NODE_ID}) SOY EL NUEVO MAESTRO!")
                
                # 1. Sincronizar IDs
                threading.Thread(target=db_sincronizar_secuencias, daemon=True).start()
                # 2. Rescatar pacientes de nodos muertos (NUEVO)
                threading.Thread(target=auditoria_nodos_caidos, daemon=True).start()
                
            else:
                SOY_EL_MAESTRO = False
                message_queue.put(f"*** ROL CAMBIADO *** {new_master_id} es el nuevo MAESTRO.")

def obtener_ids_superiores():
    """Retorna una lista de IDs de nodos con mayor prioridad (ID más alto)."""
    current_node_number = int(MY_NODE_ID.replace('node', ''))
    
    ids_superiores = []
    for node_id in NODES.keys():
        node_number = int(node_id.replace('node', ''))
        if node_number > current_node_number:
            ids_superiores.append(node_id)
            
    return sorted(ids_superiores, reverse=True)

def iniciar_eleccion():
    """Implementa la lógica estricta del Algoritmo Bully Simplificado."""
    
    ids_superiores = obtener_ids_superiores()
    
    if not ids_superiores:
        # Caso 1: Soy el ID más alto de la red. Gano por defecto.
        anunciar_maestro(MY_NODE_ID)
        return
        
    logging.info(f"Elección iniciada. Verificando nodos superiores: {ids_superiores}")
    
    # --- PRUEBA ACTIVA DE SUPERIORES ---
    # Recorremos los superiores. Si uno está vivo, cedemos inmediatamente.
    for superior_id in ids_superiores:
        # Intentamos contactar al nodo superior
        if ping_node(superior_id):
            logging.info(f"Nodo superior {superior_id} está vivo. Cediendo...")
            # Si encontramos UN SOLO superior vivo, nos rendimos y salimos.
            return 
    
    # --- DECLARACIÓN DE VICTORIA ---
    # Si el código llega aquí, significa que el bucle 'for' terminó y 
    # ping_node devolvió False para TODOS los superiores.
    # Por lo tanto, soy el nodo vivo con mayor rango.
    
    logging.info("Ningún nodo superior respondió al PING. Declarando victoria.")
    anunciar_maestro(MY_NODE_ID)

def anunciar_maestro(nuevo_maestro_id):
    """Anuncia el nuevo líder a todos los demás nodos."""
    set_master(nuevo_maestro_id)
    broadcast_message(nuevo_maestro_id, "NEW_LEADER")

def ping_node(node_id):
    """Intenta una conexión simple para ver si el nodo está escuchando."""
    ip, port = NODES[node_id]
    try:
        # Intenta una conexión con un timeout muy corto.
        with socket.create_connection((ip, port), timeout=1.0):
            return True # Conexión exitosa, el nodo está vivo.
    except Exception:
        return False # Falló la conexión, el nodo está abajo.


# ==============================================================================
#                       LÓGICA DE COMUNICACIÓN (RED)
# ==============================================================================

def send_message(recipient_id, message_payload, msg_type="MSG"):
    # ... (Lógica de send_message) ...
    if recipient_id not in NODES:
        message_queue.put(f"{MY_NODE_ID} < *Node '{recipient_id}' not found.")
        return

    recipient_ip, recipient_port = NODES[recipient_id]
    
    message = {
        "type": msg_type, 
        "sender_id": MY_NODE_ID,
        "payload": message_payload
    }

    # Lógica de reintento para operaciones críticas
    if recipient_id == get_current_master() and msg_type in ["REQUEST_ADMISSION", "REQUEST_NEW_PATIENT", "REQUEST_DISCHARGE"]:
        retries = 3
    else:
        retries = 1

    for attempt in range(retries):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client_socket:
                client_socket.settimeout(5.0)
                client_socket.connect((recipient_ip, recipient_port))
                client_socket.sendall(json.dumps(message).encode('utf-8'))
                
                ack_data = client_socket.recv(BUFFER_SIZE)
                ack_json = json.loads(ack_data.decode('utf-8'))

                if ack_json.get('status') == 'OK':
                    logging.info(f"Received ACK from '{recipient_id}' for {msg_type}")
                    if msg_type == "MSG":
                        message_queue.put(f"{MY_NODE_ID} < *{recipient_id} message received :)")
                    return
                else:
                    logging.warning(f"Received unexpected ACK from '{recipient_id}'")
                    if msg_type == "MSG":
                        message_queue.put(f"{MY_NODE_ID} < *{recipient_id} message not received :(")
        
        except (ConnectionRefusedError, socket.timeout, OSError) as e:
            logging.error(f"Error ({attempt+1}/{retries}) sending {msg_type} to '{recipient_id}': {e}")
            if attempt < retries - 1:
                time.sleep(1)
            else:
                # Si falla el último intento, inicia la elección
                if recipient_id == get_current_master() and msg_type != "HEARTBEAT":
                    message_queue.put(f"!!! FALLA CRÍTICA DE MAESTRO ({recipient_id}) detectada. Iniciando elección...")
                    threading.Thread(target=iniciar_eleccion, daemon=True).start()
    
    error_msg = f"{MY_NODE_ID} < *{recipient_id} mensaje NO recibido (Fallo después de {retries} intentos)."
    if msg_type == "MSG":
        message_queue.put(error_msg)

def broadcast_message(message_payload, msg_type="MSG"):
    # ... (Lógica de broadcast_message) ...
    logging.info(f"Broadcasting {msg_type}: {message_payload}")
    if msg_type == "MSG":
        message_queue.put(f"{MY_NODE_ID} < *Broadcasting to all nodes...")
    
    for node_id in NODES:
        if node_id == MY_NODE_ID:
            continue
        
        send_thread = threading.Thread(
            target=send_message, 
            args=(node_id, message_payload, msg_type),
            daemon=True,
            name=f"SendBroadcast-{node_id}"
        )
        send_thread.start()


# ==============================================================================
#                       LÓGICA DE BASE DE DATOS (DB)
# ==============================================================================

# --- FUNCIONES DE CONSULTA ---

def db_get_pacientes():
    # ... (Lógica de db_get_pacientes) ...
    conn = None
    try:
        conn = db_pool.getconn()
        with conn.cursor() as cursor:
            cursor.execute("SELECT paciente_id, nombre_paciente FROM PACIENTES ORDER BY paciente_id;")
            pacientes = cursor.fetchall()
            
            if not pacientes: return "* No hay pacientes registrados en la BD."
            
            output = "* Lista de Pacientes (BD Local):\n"
            for p in pacientes: output += f"  - ID: {p[0]}, Nombre: {p[1]}\n"
            return output.strip()
    except Exception as e:
        logging.error(f"Error en db_get_pacientes: {e}")
        return f"* Error al consultar la base de datos: {e}"
    finally:
        if conn: db_pool.putconn(conn)

# --- NUEVO --- Lógica de Base de Datos para Consultar Visitas
def db_get_visitas():
    """Consulta la lista de visitas de emergencia completas."""
    conn = None
    try:
        conn = db_pool.getconn()
        with conn.cursor() as cursor:
            sql = """
                SELECT 
                    v.visita_id, v.paciente_id, p.nombre_paciente, 
                    v.sala_id, v.cama_id, v.doctor_id, 
                    v.fecha_ingreso, v.fecha_alta
                FROM VISITAS_DE_EMERGENCIA v
                JOIN PACIENTES p ON v.paciente_id = p.paciente_id
                ORDER BY v.visita_id DESC;
            """
            cursor.execute(sql)
            visitas = cursor.fetchall()
            
            if not visitas:
                return "* No se han registrado visitas de emergencia."
            
            # Formatear la salida para la terminal
            output = "\n| ID | Paciente ID | Sala | Cama | Dr. | Ingreso (Fecha) | Alta (Fecha) |\n"
            output += "|---|---|---|---|---|---|---|\n"
            
            for v in visitas:
                # Formatear fechas y manejar NULL
                fecha_ingreso = v[6].strftime('%Y-%m-%d %H:%M') if v[6] else 'N/A'
                fecha_alta = v[7].strftime('%Y-%m-%d %H:%M') if v[7] else 'PENDIENTE'
                
                output += f"| {v[0]} | {v[2]} (ID {v[1]}) | {v[3]} | {v[4]} | {v[5]} | {fecha_ingreso} | {fecha_alta} |\n"

            return output.strip()

    except Exception as e:
        logging.error(f"Error en db_get_visitas: {e}")
        return f"* Error al consultar la tabla de visitas: {e}"
    finally:
        if conn:
            db_pool.putconn(conn)

def iniciar_consulta_visitas():
    """Función de control para ejecutar la consulta de visitas."""
    lista_visitas = db_get_visitas()
    message_queue.put(lista_visitas)

def db_buscar_pacientes_por_nombre(nombre):
    # ... (Lógica de db_buscar_pacientes_por_nombre) ...
    conn = None
    try:
        conn = db_pool.getconn()
        with conn.cursor() as cursor:
            sql = "SELECT paciente_id, nombre_paciente FROM PACIENTES WHERE nombre_paciente ILIKE %s ORDER BY paciente_id;"
            cursor.execute(sql, (f'%{nombre}%',))
            pacientes = cursor.fetchall()
            
            if not pacientes: return f"* No se encontraron pacientes con el nombre '{nombre}'."
            
            output = f"* Resultados de la búsqueda para '{nombre}':\n"
            for p in pacientes: output += f"  - ID: {p[0]}, Nombre: {p[1]}\n"
            output += "\n* Use este ID con /ingresar_paciente."
            return output.strip()
    except Exception as e:
        logging.error(f"Error en db_buscar_pacientes_por_nombre: {e}")
        return f"* Error al buscar en la base de datos: {e}"
    finally:
        if conn: db_pool.putconn(conn)

# --- FUNCIONES DE ESCRITURA/REPLICACIÓN ---

def db_insertar_nuevo_paciente(nombre_paciente):
    # ... (Lógica de db_insertar_nuevo_paciente) ...
    conn = None
    try:
        conn = db_pool.getconn()
        with conn.cursor() as cursor:
            sql = "INSERT INTO PACIENTES (nombre_paciente) VALUES (%s) RETURNING paciente_id;"
            cursor.execute(sql, (nombre_paciente,))
            new_id = cursor.fetchone()[0]
            conn.commit()
            logging.info(f"BD local: Nuevo paciente insertado. ID: {new_id}, Nombre: {nombre_paciente}")
            return (new_id, nombre_paciente)
    except Exception as e:
        logging.error(f"Error en db_insertar_nuevo_paciente: {e}")
        if conn: conn.rollback()
        return (None, None)
    finally:
        if conn: db_pool.putconn(conn)

def db_replicar_paciente(payload):
    # ... (Lógica de db_replicar_paciente) ...
    conn = None
    try:
        data = json.loads(payload)
        paciente_id = data['id']
        nombre_paciente = data['nombre']
        
        conn = db_pool.getconn()
        with conn.cursor() as cursor:
            sql = "INSERT INTO PACIENTES (paciente_id, nombre_paciente) VALUES (%s, %s);"
            cursor.execute(sql, (paciente_id, nombre_paciente))
            conn.commit()
            
            logging.info(f"BD local: Paciente REPLICADO. ID: {paciente_id}, Nombre: {nombre_paciente}")
            
            ack_payload = json.dumps({"id": paciente_id, "status": "OK"})
            send_message(NODO_MAESTRO, ack_payload, "ACK_REPLICATE")

    except psycopg2.errors.UniqueViolation:
        logging.warning(f"Intento de replicar paciente ID {paciente_id} que ya existe.")
        conn.rollback()
    except Exception as e:
        logging.error(f"Error en db_replicar_paciente: {e}")
        if conn: conn.rollback()
    finally:
        if conn: db_pool.putconn(conn)

def db_procesar_ingreso_maestro(paciente_id, motivo, solicitante_id=None):
    # ... (Lógica de db_procesar_ingreso_maestro) ...
    conn = None
    resultado = None
    
    try:
        conn = db_pool.getconn()
        conn.autocommit = False 
        cursor = conn.cursor()
        
        # 1. VERIFICACIONES PREVIAS
        cursor.execute("SELECT nombre_paciente FROM PACIENTES WHERE paciente_id = %s;", (paciente_id,))
        if cursor.fetchone() is None: raise ValueError("Paciente no encontrado.")
        
        # 2. ALGORITMO DE CARGA
        sql_find_bed = """
            SELECT c.cama_id, c.sala_id, d.doctor_id, ts.trabajador_id
            FROM CAMAS_DE_ATENCION c
            JOIN SALAS_DE_EMERGENCIA s ON c.sala_id = s.sala_id
            LEFT JOIN DOCTORES d ON d.estado = 'libre'
            LEFT JOIN TRABAJADORES_SOCIALES ts ON ts.sala_id_labora = c.sala_id
            WHERE c.estado = 'libre'
            ORDER BY (SELECT COUNT(*) FROM CAMAS_DE_ATENCION WHERE sala_id = c.sala_id AND estado = 'libre') DESC,
                     d.doctor_id ASC
            LIMIT 1;
        """
        cursor.execute(sql_find_bed)
        recursos = cursor.fetchone()
        
        if recursos is None or recursos[2] is None: raise Exception("No se encontraron camas o doctores disponibles.")

        cama_id, sala_id, doctor_id, trabajador_id = recursos
        
        # 3. BLOQUEO
        cursor.execute("UPDATE CAMAS_DE_ATENCION SET estado = 'ocupada' WHERE cama_id = %s;", (cama_id,))
        cursor.execute("UPDATE DOCTORES SET estado = 'ocupado' WHERE doctor_id = %s;", (doctor_id,))
        
        # 4. REGISTRO DE VISITA
        now = datetime.now()
        fecha_ingreso_str = now.strftime('%Y-%m-%d %H:%M:%S')
        folio_visita = f"{paciente_id}-{doctor_id}-{sala_id}-{now.strftime('%H%M%S%f')}"
        
        sql_insert_visita = """
            INSERT INTO VISITAS_DE_EMERGENCIA 
            (folio_visita, paciente_id, trabajador_id, doctor_id, sala_id, cama_id, motivo_ingreso, fecha_ingreso)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING visita_id;
        """
        cursor.execute(sql_insert_visita, 
                       (folio_visita, paciente_id, trabajador_id, doctor_id, sala_id, cama_id, motivo, fecha_ingreso_str))
        
        visita_id = cursor.fetchone()[0]

        # 5. COMMIT
        conn.commit()
        
        resultado = {
            'visita_id': visita_id,
            'paciente_id': paciente_id,
            'sala_id': sala_id,
            'cama_id': cama_id,
            'doctor_id': doctor_id,
            'trabajador_id': trabajador_id,
            'motivo': motivo,
            'folio': folio_visita,
            'fecha_ingreso': fecha_ingreso_str
        }
        
    except (ValueError, Exception) as e:
        if conn: conn.rollback()
        logging.error(f"Error TRANSACCIONAL en Ingreso: {e}")
        error_msg = str(e) if str(e) else "Error interno en la asignación de recursos."
        
        if solicitante_id: send_message(solicitante_id, error_msg, "CONFIRM_REGISTRO")
        else: message_queue.put(f"* ERROR: {error_msg}")
        return
        
    finally:
        if conn:
            conn.autocommit = True
            db_pool.putconn(conn)
            
    # Replicar y confirmar
    msg = f"Visita {resultado['visita_id']} asignada a Sala {resultado['sala_id']} con Dr. {resultado['doctor_id']}."
    message_queue.put(f"* MAESTRO: {msg} Replicando...")
    
    broadcast_message(json.dumps(resultado), "REPLICATE_ADMISSION")
    
    if solicitante_id: send_message(solicitante_id, msg, "CONFIRM_REGISTRO")

def db_procesar_alta_maestro(visita_id, doctor_id, solicitante_id=None):
    # ... (Lógica de db_procesar_alta_maestro) ...
    conn = None
    resultado = None
    
    try:
        conn = db_pool.getconn()
        conn.autocommit = False
        cursor = conn.cursor()
        now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        # 1. VERIFICACIONES DE SEGURIDAD
        sql_check = "SELECT doctor_id, cama_id FROM VISITAS_DE_EMERGENCIA WHERE visita_id = %s AND fecha_alta IS NULL;"
        cursor.execute(sql_check, (visita_id,))
        recursos = cursor.fetchone()
        
        if recursos is None: raise Exception("Visita no encontrada, ya dada de alta, o ID incorrecto.")
        
        doc_asignado, cama_asignada = recursos
        
        if doc_asignado != doctor_id: raise Exception(f"Solo el Doctor ID {doc_asignado} puede dar de alta esta visita.")
        
        # 2. CIERRE DE VISITA
        cursor.execute("UPDATE VISITAS_DE_EMERGENCIA SET fecha_alta = %s WHERE visita_id = %s;", 
                       (now, visita_id))
        
        # 3. LIBERACIÓN DE RECURSOS
        cursor.execute("UPDATE CAMAS_DE_ATENCION SET estado = 'libre' WHERE cama_id = %s;", (cama_asignada,))
        cursor.execute("UPDATE DOCTORES SET estado = 'libre' WHERE doctor_id = %s;", (doctor_id,))

        # 4. COMMIT
        conn.commit()
        
        resultado = {
            'visita_id': visita_id,
            'cama_id': cama_asignada,
            'doctor_id': doctor_id,
            'fecha_alta': now
        }
        
    except Exception as e:
        if conn: conn.rollback()
        error_msg = str(e) if str(e) else "Error interno al procesar el alta."
        
        if solicitante_id: send_message(solicitante_id, f"ERROR ALTA: {error_msg}", "CONFIRM_REGISTRO")
        else: message_queue.put(f"* ERROR ALTA: {error_msg}")
        return
        
    finally:
        if conn:
            conn.autocommit = True
            db_pool.putconn(conn)
            
    # Replicar y confirmar
    msg = f"Visita {visita_id} cerrada. Dr. {doctor_id} y Cama {cama_asignada} liberados."
    message_queue.put(f"* MAESTRO: {msg} Replicando...")
    
    broadcast_message(json.dumps(resultado), "REPLICATE_DISCHARGE")
    
    if solicitante_id: send_message(solicitante_id, msg, "CONFIRM_REGISTRO")

def db_replicar_ingreso(payload):
    # ... (Lógica de db_replicar_ingreso) ...
    conn = None
    try:
        data = json.loads(payload)
        
        conn = db_pool.getconn()
        conn.autocommit = False
        cursor = conn.cursor()

        # 1. INSERCIÓN DE VISITA
        sql_insert = """
            INSERT INTO VISITAS_DE_EMERGENCIA 
            (visita_id, folio_visita, paciente_id, trabajador_id, doctor_id, sala_id, cama_id, motivo_ingreso, fecha_ingreso)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
        """
        cursor.execute(sql_insert, 
                       (data['visita_id'], data['folio'], data['paciente_id'], data['trabajador_id'], 
                        data['doctor_id'], data['sala_id'], data['cama_id'], data['motivo'], data['fecha_ingreso']))

        # 2. BLOQUEO LOCAL DE RECURSOS
        cursor.execute("UPDATE CAMAS_DE_ATENCION SET estado = 'ocupada' WHERE cama_id = %s;", (data['cama_id'],))
        cursor.execute("UPDATE DOCTORES SET estado = 'ocupado' WHERE doctor_id = %s;", (data['doctor_id'],))
        
        conn.commit()
        
        logging.info(f"BD local: Ingreso REPLICADO. Visita ID: {data['visita_id']}")
        
        ack_payload = json.dumps({"visita_id": data['visita_id'], "status": "OK"})
        send_message(NODO_MAESTRO, ack_payload, "ACK_REPLICATE")

    except psycopg2.errors.UniqueViolation:
        logging.warning(f"Intento de replicar visita ID {data['visita_id']} que ya existe.")
        conn.rollback()
    except Exception as e:
        logging.error(f"Error al replicar ingreso: {e}")
        if conn: conn.rollback()
    finally:
        if conn:
            conn.autocommit = True
            db_pool.putconn(conn)

def db_replicar_alta(payload):
    # ... (Lógica de db_replicar_alta) ...
    conn = None
    try:
        data = json.loads(payload)
        
        conn = db_pool.getconn()
        conn.autocommit = False
        cursor = conn.cursor()

        # 1. CIERRE DE VISITA
        cursor.execute("UPDATE VISITAS_DE_EMERGENCIA SET fecha_alta = %s WHERE visita_id = %s;", 
                       (data['fecha_alta'], data['visita_id']))

        # 2. LIBERACIÓN LOCAL DE RECURSOS
        cursor.execute("UPDATE CAMAS_DE_ATENCION SET estado = 'libre' WHERE cama_id = %s;", (data['cama_id'],))
        cursor.execute("UPDATE DOCTORES SET estado = 'libre' WHERE doctor_id = %s;", (data['doctor_id'],))
        
        conn.commit()
        
        logging.info(f"BD local: Alta REPLICADA. Visita ID: {data['visita_id']}")
        
        ack_payload = json.dumps({"visita_id": data['visita_id'], "status": "OK"})
        send_message(NODO_MAESTRO, ack_payload, "ACK_REPLICATE")

    except Exception as e:
        logging.error(f"Error al replicar alta: {e}")
        if conn: conn.rollback()
    finally:
        if conn:
            conn.autocommit = True
            db_pool.putconn(conn)

# --- Lógica de Sincronización de Secuencias (Al tomar el rol de Maestro)
def db_sincronizar_secuencias():
    """Sincroniza los contadores SERIAL + margen de seguridad."""
    tables_to_sync = {
        "PACIENTES": "pacientes_paciente_id_seq",
        "VISITAS_DE_EMERGENCIA": "visitas_de_emergencia_visita_id_seq"
    }
    conn = None
    try:
        conn = db_pool.getconn()
        cursor = conn.cursor()
        for table, sequence in tables_to_sync.items():
            cursor.execute(f"SELECT MAX({table[:-1]}_id) FROM {table};")
            max_id = cursor.fetchone()[0] or 0
            # MARGEN DE SEGURIDAD: +2 para saltar cualquier ID "fantasma" reciente
            new_val = max_id + 2
            cursor.execute(f"SELECT setval('{sequence}', %s, true);", (new_val,))
            logging.info(f"SYNC: {table} ajustada a {new_val}")
        conn.commit()
    except Exception as e:
        logging.error(f"ERROR SYNC: {e}")
    finally:
        if conn: db_pool.putconn(conn)

def db_rescatar_pacientes_de_sala(sala_muerta_id):
    """
    Mueve pacientes de una sala caída a la sala de ESTE nodo (Nuevo Maestro).
    """
    # Calculamos el ID de mi sala basado en mi nombre (node3 -> sala 3)
    mi_sala_id = int(MY_NODE_ID.replace('node', ''))
    
    conn = None
    try:
        conn = db_pool.getconn()
        conn.autocommit = False
        cursor = conn.cursor()
        
        # 1. Buscar víctimas (Pacientes activos en la sala muerta)
        sql_victimas = "SELECT visita_id, paciente_id FROM VISITAS_DE_EMERGENCIA WHERE sala_id = %s AND fecha_alta IS NULL;"
        cursor.execute(sql_victimas, (sala_muerta_id,))
        victimas = cursor.fetchall()
        
        if not victimas:
            return # No hay nadie a quien rescatar
            
        logging.info(f"RESCATE: Encontrados {len(victimas)} pacientes en Sala {sala_muerta_id} caída.")
        
        for visita in victimas:
            visita_id = visita[0]
            
            # 2. Encontrar recursos libres en MI sala (Maestro)
            # Busca cama y doctor libres en mi sala
            sql_recursos = """
                SELECT c.cama_id, d.doctor_id 
                FROM CAMAS_DE_ATENCION c
                JOIN DOCTORES d ON d.estado = 'libre'
                WHERE c.sala_id = %s AND c.estado = 'libre'
                LIMIT 1;
            """
            cursor.execute(sql_recursos, (mi_sala_id,))
            recursos = cursor.fetchone()
            
            if recursos:
                nueva_cama, nuevo_doctor = recursos
                
                # 3. Actualizar la visita (Transferencia)
                sql_update = """
                    UPDATE VISITAS_DE_EMERGENCIA 
                    SET sala_id = %s, cama_id = %s, doctor_id = %s, 
                        motivo_ingreso = motivo_ingreso || ' (RESCATADO DE SALA ' || %s || ')'
                    WHERE visita_id = %s;
                """
                cursor.execute(sql_update, (mi_sala_id, nueva_cama, nuevo_doctor, sala_muerta_id, visita_id))
                
                # 4. Ocupar nuevos recursos
                cursor.execute("UPDATE CAMAS_DE_ATENCION SET estado = 'ocupada' WHERE cama_id = %s", (nueva_cama,))
                cursor.execute("UPDATE DOCTORES SET estado = 'ocupado' WHERE doctor_id = %s", (nuevo_doctor,))
                
                logging.info(f"RESCATE EXITOSO: Visita {visita_id} movida a Sala {mi_sala_id}")
            else:
                logging.warning(f"RESCATE FALLIDO: No hay camas en Sala {mi_sala_id} para visita {visita_id}")

        conn.commit()
        
        # Notificar a todos del cambio
        message_queue.put(f"*** ALERTA: Pacientes de Sala {sala_muerta_id} han sido redistribuidos a Sala {mi_sala_id} ***")

    except Exception as e:
        logging.error(f"Error en rescate: {e}")
        if conn: conn.rollback()
    finally:
        if conn: db_pool.putconn(conn)

# ==============================================================================
#                       FUNCIONES DE CONTROL DE FLUJO (APPS)
# ==============================================================================
# ESTAS FUNCIONES DEBEN ESTAR DEFINIDAS ANTES DE input_handler

def _procesar_solicitud_registro_local(nombre_paciente, solicitante_id=None):
    """
    (SOLO EL LÍDER) Función central para registrar y luego replicar.
    """
    
    new_id, nombre = db_insertar_nuevo_paciente(nombre_paciente)
    
    if new_id is not None:
        message_queue.put(f"* MAESTRO: Paciente '{nombre}' registrado localmente con ID {new_id}. Replicando...")
        
        payload = json.dumps({"id": new_id, "nombre": nombre})
        broadcast_message(payload, "REPLICATE_PATIENT")
        
        if solicitante_id:
            msg_confirm = f"Paciente '{nombre}' registrado con ID {new_id}"
            send_message(solicitante_id, msg_confirm, "CONFIRM_REGISTRO")
    
    else:
        err_msg = f"* MAESTRO: Error al registrar al paciente '{nombre_paciente}' en la BD."
        message_queue.put(err_msg)
        if solicitante_id:
            send_message(solicitante_id, err_msg, "CONFIRM_REGISTRO")

def iniciar_registro_paciente(nombre_paciente):
    """
    Función llamada por el input_handler para iniciar el proceso
    de registro de un paciente.
    """
    if SOY_EL_MAESTRO:
        logging.info("Soy MAESTRO, procesando registro localmente.")
        _procesar_solicitud_registro_local(nombre_paciente, solicitante_id=None)
    else:
        logging.info(f"Soy SEGUIDOR, enviando solicitud a {NODO_MAESTRO}.")
        message_queue.put(f"* Enviando solicitud de registro para '{nombre_paciente}' a {NODO_MAESTRO}...")
        send_message(NODO_MAESTRO, nombre_paciente, "REQUEST_NEW_PATIENT")

def iniciar_busqueda_paciente(nombre):
    # ... (Lógica de iniciar_busqueda_paciente) ...
    lista_pacientes = db_buscar_pacientes_por_nombre(nombre)
    message_queue.put(lista_pacientes)


def _procesar_solicitud_ingreso_local(payload, solicitante_id=None):
    # ... (Lógica de _procesar_solicitud_ingreso_local) ...
    try:
        data = json.loads(payload)
        paciente_id = data['paciente_id']
        motivo = data['motivo']
    except:
        logging.error("Payload de ingreso mal formado.")
        return
        
    db_procesar_ingreso_maestro(paciente_id, motivo, solicitante_id)


def iniciar_ingreso_paciente(paciente_id, motivo):
    # ... (Lógica de iniciar_ingreso_paciente) ...
    if SOY_EL_MAESTRO:
        logging.info("Soy MAESTRO, procesando ingreso localmente.")
        db_procesar_ingreso_maestro(paciente_id, motivo, solicitante_id=None)
    else:
        logging.info(f"Soy SEGUIDOR, enviando solicitud a {NODO_MAESTRO}.")
        
        payload_data = {'paciente_id': paciente_id, 'motivo': motivo}
        payload_json = json.dumps(payload_data)
        
        message_queue.put(f"* Enviando solicitud de ingreso para Paciente ID {paciente_id} a {NODO_MAESTRO}...")
        send_message(NODO_MAESTRO, payload_json, "REQUEST_ADMISSION")

def auditoria_nodos_caidos():
    """
    Recorre todos los nodos. Si uno no responde al PING, ejecuta el rescate de su sala.
    Se ejecuta solo cuando me convierto en Maestro.
    """
    logging.info("Iniciando auditoría de nodos caídos para redistribución...")
    
    for node_id in NODES:
        if node_id == MY_NODE_ID:
            continue # No me audito a mí mismo
            
        # Si el ping falla, asumimos que el nodo está muerto y rescatamos sus pacientes
        if not ping_node(node_id):
            logging.warning(f"AUDITORÍA: Nodo {node_id} no responde. Iniciando protocolo de rescate...")
            
            sala_caida_id = int(node_id.replace('node', ''))
            db_rescatar_pacientes_de_sala(sala_caida_id)

# ==============================================================================
#                      BLOQUE DE RED Y MANEJO DE CONEXIONES
# ==============================================================================

def handle_connection(conn, addr):
    # ... (Lógica de handle_connection) ...
    logging.info(f"Accepted connection from {addr}")
    
    try:
        data = conn.recv(BUFFER_SIZE)
        if not data: return
        
        message_json = data.decode('utf-8')
        message_data = json.loads(message_json)

        sender = message_data.get('sender_id')
        payload = message_data.get('payload')
        msg_type = message_data.get('type') 

        # --- Lógica de procesamiento basada en el tipo ---
        
        if msg_type == "HEARTBEAT":
            logging.debug(f"Recibido HEARTBEAT de {sender}")
            if sender == get_current_master():
                ack_message = { "type": "HEARTBEAT_ACK", "status": "OK" }
                conn.sendall(json.dumps(ack_message).encode('utf-8'))
            return

        elif msg_type == "MSG":
            message_queue.put(f"<{sender}> {payload}")
        
        elif msg_type == "REQUEST_ADMISSION":
            if SOY_EL_MAESTRO:
                logging.info(f"Recibida REQUEST_ADMISSION de {sender} con payload: {payload}")
                _procesar_solicitud_ingreso_local(payload, sender)
        
        # --- CORRECCIÓN INTEGRADA (Desempaquetar JSON de alta) ---
        elif msg_type == "REQUEST_DISCHARGE":
            if SOY_EL_MAESTRO:
                logging.info(f"Recibida REQUEST_DISCHARGE de {sender} con payload: {payload}")
                try:
                    data = json.loads(payload) 
                    db_procesar_alta_maestro(data['visita_id'], data['doctor_id'], sender)
                except Exception as e:
                    logging.error(f"Error al procesar alta de {sender}: {e}")
                    send_message(sender, f"ERROR: Payload de alta mal formado o ID inválido.", "CONFIRM_REGISTRO")
        
        elif msg_type == "REQUEST_NEW_PATIENT":
            if SOY_EL_MAESTRO:
                _procesar_solicitud_registro_local(payload, sender)
        
        elif msg_type == "REPLICATE_PATIENT":
            if not SOY_EL_MAESTRO: db_replicar_paciente(payload)
        elif msg_type == "REPLICATE_ADMISSION":
            if not SOY_EL_MAESTRO: db_replicar_ingreso(payload)
        elif msg_type == "REPLICATE_DISCHARGE":
            if not SOY_EL_MAESTRO: db_replicar_alta(payload)
        elif msg_type == "ACK_REPLICATE":
            if SOY_EL_MAESTRO: logging.info(f"CONSENSO: {sender} confirmó la replicación: {payload}")
        elif msg_type == "CONFIRM_REGISTRO":
            message_queue.put(f"* [Confirmación de {sender}]: {payload}")
        
        elif msg_type == "NEW_LEADER":
            nuevo_maestro = payload
            set_master(nuevo_maestro)
            message_queue.put(f"*** ANUNCIO *** {nuevo_maestro} es el nuevo MAESTRO.")

        # --- Enviar Acknowledgment de red estándar (para mensajes de negocio) ---
        ack_message = { "type": "ACK", "status": "OK" }
        conn.sendall(json.dumps(ack_message).encode('utf-8'))

    except json.JSONDecodeError:
        logging.error(f"Failed to decode JSON from {addr}")
    except Exception as e:
        logging.error(f"An error occurred with connection {addr}: {e}")
    finally:
        conn.close()

def start_server():
    # ... (Lógica de start_server) ...
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    
    try:
        server_socket.bind((HOST, PORT))
    except OSError as e:
        logging.error(f"Failed to bind to {HOST}:{PORT}: {e}")
        message_queue.put(f"[ERROR] Could not start server. Is port {PORT} busy?")
        return

    server_socket.listen(5)
    logging.info(f"Server for '{MY_NODE_ID}' is listening on {HOST}:{PORT}")

    while True:
        try:
            conn, addr = server_socket.accept()
            handler_thread = threading.Thread(
                target=handle_connection, 
                args=(conn, addr),
                daemon=True,
                name=f"Handler-{addr}"
            )
            handler_thread.start()
        except Exception as e:
            logging.error(f"Error in server loop: {e}")
            break
    server_socket.close()

def health_check_master():
    """Hilo de background para verificar la salud del nodo maestro."""
    while True:
        time.sleep(TIEMPO_HEARTBEAT)
        
        if SOY_EL_MAESTRO:
            continue
            
        master_id = get_current_master()
        if master_id == MY_NODE_ID:
             continue

        master_ip, master_port = NODES[master_id]
        
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(TIMEOUT_DETECCION)
                s.connect((master_ip, master_port))
                
                heartbeat_msg = { "type": "HEARTBEAT", "sender_id": MY_NODE_ID }
                s.sendall(json.dumps(heartbeat_msg).encode('utf-8'))
                
                # --- CORRECCIÓN CLAVE ---
                ack_data = s.recv(BUFFER_SIZE)
                
                if not ack_data:
                    logging.warning(f"Maestro {master_id} cerró la conexión sin respuesta. Reintentando.")
                    continue # Vuelve al inicio del loop
                
                ack_json = json.loads(ack_data.decode('utf-8'))
                
                if ack_json.get('type') == 'HEARTBEAT_ACK':
                    logging.debug(f"HEARTBEAT_ACK de {master_id} recibido.")
                else:
                    logging.warning(f"ACK inesperado del maestro {master_id}. Iniciando elección.")
                    iniciar_eleccion()
                    
        except (ConnectionRefusedError, socket.timeout, OSError) as e:
            # Si falla la conexión, iniciamos la elección.
            logging.error(f"Falla de conexión con el maestro {master_id}. Iniciando elección: {e}")
            iniciar_eleccion()


# ==============================================================================
#                       MODIFICACIÓN DE input_handler
# ==============================================================================

def input_handler():
    # ... (Lógica de input_handler) ...
    while True:
        try:
            raw_input = input() 
            if not raw_input.strip():
                message_queue.put(None)
                continue

            command_parts = raw_input.split(' ', 2) 
            command = command_parts[0].lower()

            if command.startswith('/'):
                
                if command == '/quit':
                    os._exit(0)
                
                elif command == '/pacientes':
                    lista_pacientes = db_get_pacientes()
                    message_queue.put(lista_pacientes)

                # --- NUEVO COMANDO: CONSULTAR VISITAS ---
                elif command == '/visitas':
                    iniciar_consulta_visitas()
                
                elif command == '/registrar_paciente':
                    if len(command_parts) >= 2:
                        nombre_paciente = " ".join(command_parts[1:]).strip()
                        if nombre_paciente:
                            iniciar_registro_paciente(nombre_paciente)
                        else:
                            message_queue.put("* Uso: /registrar_paciente <Nombre Apellido>")
                    else:
                        message_queue.put("* Uso: /registrar_paciente <Nombre Apellido>")

                elif command == '/buscar_paciente':
                    if len(command_parts) >= 2:
                        nombre_busqueda = " ".join(command_parts[1:]).strip()
                        if nombre_busqueda:
                            iniciar_busqueda_paciente(nombre_busqueda)
                        else:
                            message_queue.put("* Uso: /buscar_paciente <Nombre Completo o Parcial>")
                    else:
                        message_queue.put("* Uso: /buscar_paciente <Nombre Completo o Parcial>")

                elif command == '/ingresar_paciente':
                    if len(command_parts) == 3:
                        try:
                            paciente_id = int(command_parts[1])
                            motivo = command_parts[2].strip()
                            if motivo:
                                iniciar_ingreso_paciente(paciente_id, motivo)
                            else:
                                message_queue.put("* Uso: /ingresar_paciente <ID_Paciente> <Motivo>")
                        except ValueError:
                            message_queue.put("* El ID del paciente debe ser un número entero.")
                    else:
                        message_queue.put("* Uso: /ingresar_paciente <ID_Paciente> <Motivo de ingreso>")
                
                elif command == '/alta_paciente':
                    if len(command_parts) == 3:
                        try:
                            visita_id = int(command_parts[1])
                            doctor_id = int(command_parts[2])
                            
                            if visita_id > 0 and doctor_id > 0:
                                
                                payload_data = {'visita_id': visita_id, 'doctor_id': doctor_id}
                                payload_json = json.dumps(payload_data)

                                if SOY_EL_MAESTRO:
                                    db_procesar_alta_maestro(visita_id, doctor_id, solicitante_id=None)
                                else:
                                    message_queue.put(f"* Enviando solicitud de alta para Visita ID {visita_id} a {NODO_MAESTRO}...")
                                    send_message(NODO_MAESTRO, payload_json, "REQUEST_DISCHARGE")
                            else:
                                message_queue.put("* Los IDs de Visita y Doctor deben ser mayores a cero.")
                                
                        except ValueError:
                            message_queue.put("* Los IDs deben ser números enteros.")
                    else:
                        message_queue.put("* Uso: /alta_paciente <ID_Visita> <ID_Doctor>")

                else:
                    message_queue.put(f"* Comando desconocido. Comandos: /quit, /pacientes, /visitas, /registrar_paciente, /buscar_paciente, /ingresar_paciente, /alta_paciente")
            
            else:
                parts = raw_input.split(' ', 1)
                if len(parts) == 2:
                    recipient_id, msg_text = parts
                    
                    if recipient_id.lower() == 'broadcast':
                        broadcast_message(msg_text, msg_type="MSG")

                    elif recipient_id == MY_NODE_ID:
                       message_queue.put(f"{MY_NODE_ID} < *No puedes enviarte mensajes a ti mismo.")
                    
                    else:
                       send_message(recipient_id, msg_text, "MSG")
                else:
                    message_queue.put(f"{MY_NODE_ID} < *Uso: <node_id | broadcast> <message>")
        
        except (EOFError, KeyboardInterrupt):
            os._exit(0)

# ==============================================================================
#                      PUNTO DE ENTRADA PRINCIPAL
# ==============================================================================

if __name__ == "__main__":
    # ... (Lógica de __main__) ...
    if len(sys.argv) != 2 or sys.argv[1] not in NODES:
        print("Usage: python hospital_middleware.py <node_id>")
        print(f"Available nodes: {list(NODES.keys())}")
        sys.exit(1)
    
    MY_NODE_ID = sys.argv[1]
    PORT = NODES[MY_NODE_ID][1]

    if MY_NODE_ID == NODO_MAESTRO:
        SOY_EL_MAESTRO = True

    logging.basicConfig(
        level=logging.INFO, 
        format='%(asctime)s - %(threadName)s - %(levelname)s - %(message)s',
        filename=f'{MY_NODE_ID}.log',
        filemode='w'
    )

    monitor_thread = threading.Thread(
        target=health_check_master, 
        daemon=True, 
        name="MonitorThread"
    )
    monitor_thread.start()

    logging.info(f"Conectando al pool de base de datos en {DB_CONFIG['host']}...")
    
    server_thread = threading.Thread(
        target=start_server, 
        daemon=True, 
        name="ServerThread"
    )
    server_thread.start()
    
    input_thread = threading.Thread(
        target=input_handler, 
        daemon=True, 
        name="InputThread"
    )
    input_thread.start()

    print(f"--- Nodo '{MY_NODE_ID}' (Hospital Middleware) iniciado ---")
    if SOY_EL_MAESTRO:
        print("--- ROL: NODO MAESTRO ---")
    else:
        print(f"--- ROL: SEGUIDOR (Maestro es {NODO_MAESTRO}) ---")
        
    print(f"Conectado a la BD 'hospital_db' en localhost.")
    print("Comandos: /registrar_paciente <nombre>, /pacientes, /quit")
    print("Mensajería: <node_id | broadcast> <message>")
    
    prompt = f"{MY_NODE_ID} > "
    print(prompt, end="", flush=True)
    
    while True:
        try:
            message = message_queue.get() 
            
            if message is None:
                print(prompt, end="", flush=True)
                continue
            
            print(f"\r\033[K{message}")
            print(prompt, end="", flush=True)
            
        except (KeyboardInterrupt, EOFError):
            print("\nShutting down.")
            os._exit(0)