"""
WM_Central - Central de control de WaterManagement.

Uso: python WM_Central.py <puerto_escucha> <ip_broker:puerto> [--db wm.db]

Comunicación:
  - Sockets (protocol.py) con los Monitores (WM_WS_M): alta, averías y latido.
  - Kafka (kafka_comun.py) con los Engines (WM_WS_E) y los Operadores (WM_FO).
  - SQLite para estaciones, operadores, riegos y eventos.

Seguridad (Release 2): solo se admiten WS dadas de alta en el Registry (tabla registro_ws).
  1) Autenticación, en claro, solo con reto-respuesta (la credencial nunca viaja):
       AUTH#<id_ws>[#MANUAL]  -> RETO#<reto> | KO#NO_REGISTRADA | KO#CLAVES_REVOCADAS | KO#ID_INVALIDO
       RESP#<HMAC(credencial, reto|id)> -> OK#<version>#<HMAC(credencial, CENTRAL|reto|id|version)> | KO#AUTH_FALLIDA
     El Monitor comprueba también la prueba de la Central (autenticación mutua).
  2) A partir de ahí, TODO va cifrado con AES-256-GCM: E#<paquete>, y dentro lo que sigue.

Mensajes Monitor -> Central (socket, ya cifrados):
  REG#<id_ws>#<ubicacion>#<OK|KO>  alta o reconexión, con la salud actual
                                                -> OK#<id_ws>#<estado> | KO#<motivo>
  FUGA#<id_ws>              avería detectada    -> OK#<id_ws>          | KO#<motivo>
  RESUELTO#<id_ws>          avería resuelta     -> OK#<id_ws>          | KO#<motivo>
  VIVO#<id_ws>              latido cada 3 s     -> OK#<id_ws>          | KO#<motivo>
Si un Monitor pasa TIMEOUT_MONITOR segundos sin enviar nada, su WS queda DESCONECTADA.
"""

import argparse
import re
import socket
import sqlite3
import threading
import time

import seguridad
from protocol import (ENQ, ACK, FinConversacion, recibir_byte,
                      recibir_mensaje, enviar_mensaje, unir, separar)
from kafka_comun import (TOPIC_SOLICITUDES, TOPIC_RESPUESTAS, TOPIC_ORDENES,
                         TOPIC_TELEMETRIA, TOPIC_ESTADO_RED, asegurar_topics,
                         crear_productor, crear_consumidor, enviar, mensajes, ip_local)

# =========================================================
# CONFIGURACIÓN
# =========================================================

DISPONIBLE = "DISPONIBLE"
REGANDO = "REGANDO"
FUGA = "FUGA"
FUERA_SERVICIO = "FUERA_SERVICIO"
DESCONECTADA = "DESCONECTADA"

TIMEOUT_MONITOR = 10        # s sin noticias del Monitor -> DESCONECTADA
TIMEOUT_AUTORIZACION = 5    # s que esperamos a que el Engine abra la válvula
TIMEOUT_TELEMETRIA = 5      # s sin telemetría durante un riego -> se da por terminado
PERIODO_AVISOS_CLIMA = 1    # s entre revisiones de la tabla avisos_clima (la escribe API_Central)
PERIODO_ESTADO_RED = 5      # s entre publicaciones del estado de la red
OPERADORES_INICIALES = ["FO-01", "FO-02", "FO-03", "FO-04", "FO-05"]
ID_VALIDO = re.compile(r"^[A-Za-z0-9_-]{1,20}$")
FINALES_CORRECTOS = {"LIMITE_TIEMPO", "FINALIZADO_EN_WS"}


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] [CENTRAL] {msg}", flush=True)


# =========================================================
# BASE DE DATOS (SQLite)
# =========================================================

class BaseDatos:
    def __init__(self, ruta):
        self.ruta = ruta
        self.conn = sqlite3.connect(ruta, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.lock = threading.Lock()
        with self.lock, self.conn:
            self.conn.executescript("""
                CREATE TABLE IF NOT EXISTS estaciones (
                    id TEXT PRIMARY KEY,
                    ubicacion TEXT NOT NULL,
                    estado TEXT NOT NULL,
                    bloqueada INTEGER NOT NULL DEFAULT 0,
                    caudal REAL NOT NULL DEFAULT 0,
                    volumen REAL NOT NULL DEFAULT 0,
                    id_fo TEXT,
                    actualizado TEXT
                );
                CREATE TABLE IF NOT EXISTS operadores (
                    id TEXT PRIMARY KEY,
                    alta TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS riegos (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    id_ws TEXT NOT NULL,
                    id_fo TEXT,
                    inicio TEXT,
                    fin TEXT,
                    volumen REAL,
                    duracion REAL,
                    motivo TEXT
                );
                CREATE TABLE IF NOT EXISTS eventos (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    texto TEXT NOT NULL
                );
            """)
            for id_fo in OPERADORES_INICIALES:
                self.conn.execute("INSERT OR IGNORE INTO operadores VALUES (?, ?)",
                                  (id_fo, _ahora()))
            # Release 2: alerta de clima de cada WS. Si la BD es de antes y no tiene la
            # columna, se añade sin perder los datos que ya había.
            columnas = [c["name"] for c in self.conn.execute("PRAGMA table_info(estaciones)")]
            if "alerta_clima" not in columnas:
                self.conn.execute("ALTER TABLE estaciones ADD COLUMN alerta_clima TEXT")
            # Release 2: avisos de clima que deja API_Central (cuando se los envía WM_W).
            # Cada aviso es una fila nueva; la Central los procesa en orden y los marca.
            self.conn.execute("""
                CREATE TABLE IF NOT EXISTS avisos_clima (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    id_ws TEXT NOT NULL,
                    tipo TEXT NOT NULL,          -- ALERTA o CANCELACION
                    motivo TEXT,                 -- HELADA o LLUVIA (solo en ALERTA)
                    detalle TEXT,                -- ciudad, temperatura...
                    ip TEXT,                     -- IP de WM_W, para la auditoría
                    procesado INTEGER NOT NULL DEFAULT 0
                )
            """)

    def cargar_estaciones(self):
        with self.lock:
            return [dict(f) for f in self.conn.execute("SELECT * FROM estaciones")]

    def guardar_estacion(self, ws):
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT OR REPLACE INTO estaciones (id, ubicacion, estado, bloqueada, caudal,"
                " volumen, id_fo, actualizado, alerta_clima) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (ws.id, ws.ubicacion, ws.estado, int(ws.bloqueada),
                 round(ws.caudal, 2), round(ws.volumen, 2), ws.id_fo, _ahora(), ws.alerta_clima))

    def avisos_clima_pendientes(self):
        """Avisos de clima que la Central todavía no ha procesado, en el orden en que llegaron."""
        with self.lock:
            return [dict(f) for f in self.conn.execute(
                "SELECT * FROM avisos_clima WHERE procesado = 0 ORDER BY id")]

    def marcar_aviso_clima(self, id_aviso):
        with self.lock, self.conn:
            self.conn.execute("UPDATE avisos_clima SET procesado = 1 WHERE id = ?", (id_aviso,))

    def operador_existe(self, id_fo):
        with self.lock:
            return self.conn.execute("SELECT 1 FROM operadores WHERE id = ?",
                                     (id_fo,)).fetchone() is not None

    def alta_operador(self, id_fo):
        with self.lock, self.conn:
            self.conn.execute("INSERT OR IGNORE INTO operadores VALUES (?, ?)", (id_fo, _ahora()))

    def operadores(self):
        with self.lock:
            return [f["id"] for f in self.conn.execute("SELECT id FROM operadores ORDER BY id")]

    def guardar_riego(self, id_ws, id_fo, inicio, volumen, duracion, motivo):
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT INTO riegos (id_ws, id_fo, inicio, fin, volumen, duracion, motivo)"
                " VALUES (?, ?, ?, ?, ?, ?, ?)",
                (id_ws, id_fo, inicio, _ahora(), round(volumen, 2), round(duracion, 1), motivo))

    def evento(self, texto):
        with self.lock, self.conn:
            self.conn.execute("INSERT INTO eventos (ts, texto) VALUES (?, ?)", (_ahora(), texto))


def _ahora():
    return time.strftime("%Y-%m-%d %H:%M:%S")


# =========================================================
# ESTACIÓN (estado que la Central conoce de cada WS)
# =========================================================

class Estacion:
    def __init__(self, id_ws, ubicacion, bloqueada=False, revocada=False, alerta_clima=None):
        self.id = id_ws
        self.ubicacion = ubicacion
        self.revocada = revocada  # sus claves se han revocado: fuera de servicio hasta que se reautentique
        self.conectada = False   # hay un Monitor registrado y vivo
        self.averia = False      # el Monitor ha avisado de FUGA
        self.bloqueada = bloqueada  # orden de la Central (persistente)
        self.alerta_clima = alerta_clima  # "HELADA"/"LLUVIA" si WM_W ha avisado de mal clima; None si no
        self.regando = False
        self.caudal = 0.0
        self.volumen = 0.0
        self.id_fo = None
        self.inicio_riego = None       # time.time() del INICIO
        self.ultima_telemetria = 0.0
        self.reserva = None            # (id_fo, instante) mientras se espera al Engine

    @property
    def estado(self):
        """El estado se deduce de los indicadores, por orden de prioridad."""
        if self.revocada:
            return FUERA_SERVICIO
        if not self.conectada:
            return DESCONECTADA
        if self.averia:
            return FUGA
        if self.bloqueada:
            return FUERA_SERVICIO
        if self.regando:
            return REGANDO
        # Después de REGANDO: si llega una alerta durante un riego, el riego sigue y la WS
        # pasa a FUERA_SERVICIO en cuanto termina (no se aceptan riegos nuevos)
        if self.alerta_clima:
            return FUERA_SERVICIO
        return DISPONIBLE

    def resumen(self):
        return {"id": self.id, "ubicacion": self.ubicacion, "estado": self.estado,
                "caudal": round(self.caudal, 2), "volumen": round(self.volumen, 2),
                "id_fo": self.id_fo if self.regando else None, "alerta_clima": self.alerta_clima}


# =========================================================
# CENTRAL
# =========================================================

class Central:
    def __init__(self, puerto, broker, ruta_db):
        self.puerto = puerto
        self.broker = broker
        self.db = BaseDatos(ruta_db)
        self.lock = threading.RLock()
        self.conexiones = {}   # {id_ws: socket del Monitor}
        self.ws = {}
        # Release 2: claves de las WS (las credenciales las deja el Registry en la misma BD)
        self.claves = seguridad.GestorClaves(self.db.conn, self.db.lock, ruta_db)
        self.auditoria = seguridad.Auditoria(self.db.conn, self.db.lock, ruta_db + ".auditoria.jsonl")
        # Kafka cifrado: un "enlace" por topic (cada uno lleva su contador anti-repetición)
        self.enlace_ordenes = seguridad.EnlaceKafka("ordenes")
        self.enlace_telemetria = seguridad.EnlaceKafka("telemetria")
        self.enlace_solicitudes = seguridad.EnlaceKafka("solicitudes")
        self._avisos = {}      # para no repetir el mismo aviso de seguridad cada segundo
        revocadas = self.claves.revocadas()
        # Punto 1: al arrancar, cargar las WS de la BD. Todas DESCONECTADAS
        # hasta que su Monitor vuelva a conectar.
        for fila in self.db.cargar_estaciones():
            self.ws[fila["id"]] = Estacion(fila["id"], fila["ubicacion"], bool(fila["bloqueada"]),
                                           fila["id"] in revocadas, fila["alerta_clima"])
        for ws in self.ws.values():
            self.db.guardar_estacion(ws)
        self.productor = None

    # ---------------- utilidades ----------------

    def evento(self, texto):
        log(texto)
        self.db.evento(texto)

    def auditar(self, origen, accion, resultado="OK", detalle="", ip=None):
        """Anota en el registro de auditoría: quién, desde dónde, qué y con qué resultado."""
        try:
            self.auditoria.registrar(origen, accion, resultado, detalle, ip)
        except Exception as e:      # la auditoría nunca debe tumbar a la Central
            log(f"No se pudo auditar {accion}: {e}")

    def actualizar(self, ws, estado_anterior):
        """Guarda la WS y, si su estado ha cambiado, lo anuncia."""
        self.db.guardar_estacion(ws)
        if ws.estado != estado_anterior:
            self.evento(f"{ws.id}: {estado_anterior} -> {ws.estado}")
            self.mostrar_panel()
            self.publicar_estado_red()

    def responder_fo(self, id_fo, tipo, id_ws, **datos):
        if self.productor and id_fo:
            enviar(self.productor, TOPIC_RESPUESTAS,
                   dict(tipo=tipo, id_fo=id_fo, id_ws=id_ws, **datos), clave=id_fo)

    def orden_engine(self, id_ws, tipo, **datos):
        """Las órdenes a los Engines van cifradas con la clave de esa WS."""
        if not self.productor:
            return
        clave = self.claves.clave(id_ws)
        if clave is None:
            log(f"Sin clave vigente para {id_ws}: no puedo enviarle la orden {tipo}")
            return
        sobre = self.enlace_ordenes.cifrar(clave, id_ws, dict(tipo=tipo, id_ws=id_ws, **datos))
        enviar(self.productor, TOPIC_ORDENES, sobre, clave=id_ws)

    def abrir_kafka(self, sobre, enlace, canal):
        """Descifra un mensaje de un Engine. Devuelve el mensaje, o None si hay que descartarlo
        (sin cifrar, de una WS sin clave o revocada, manipulado o repetido)."""
        id_ws = sobre.get("ws")
        motivo = None
        if sobre.get("tipo") != "CIFRADO" or not isinstance(id_ws, str) or not isinstance(sobre.get("e"), str):
            motivo, id_ws = f"mensaje de {canal} sin cifrar", str(id_ws)[:30]
        else:
            clave = self.claves.clave(id_ws)
            if clave is None:
                motivo = "la WS no está registrada o tiene las claves revocadas"
            else:
                try:
                    mensaje = enlace.descifrar(clave, id_ws, sobre)
                    if mensaje.get("id_ws") != id_ws:
                        raise seguridad.ErrorCanal("el ID del mensaje no coincide con el de la clave")
                    mensaje.setdefault("ip", sobre.get("ip"))     # IP que declara el emisor (va fuera del cifrado)
                    return mensaje
                except seguridad.ErrorCanal as e:
                    motivo = str(e)
        ahora = time.time()
        if ahora - self._avisos.get((id_ws, motivo), 0) > 30:     # como mucho un aviso cada 30 s
            self._avisos[(id_ws, motivo)] = ahora
            log(f"Descarto un mensaje de Kafka ({canal}) de {id_ws}: {motivo}")
            self.auditar(id_ws, "MENSAJE_KAFKA_DESCARTADO", "ALERTA", f"{canal}: {motivo}")
        return None

    def publicar_estado_red(self):
        if self.productor:
            with self.lock:
                foto = [ws.resumen() for ws in sorted(self.ws.values(), key=lambda w: w.id)]
            enviar(self.productor, TOPIC_ESTADO_RED, {"tipo": "ESTADO_RED", "estaciones": foto})

    # ---------------- panel (consola) ----------------

    def mostrar_panel(self):
        with self.lock:
            lineas = ["", "=" * 86,
                      f"{'ID':<10}{'UBICACIÓN':<24}{'ESTADO':<16}{'CAUDAL L/min':>13}"
                      f"{'VOLUMEN L':>11}  {'OPERADOR':<10}",
                      "-" * 86]
            for ws in sorted(self.ws.values(), key=lambda w: w.id):
                regando = ws.estado == REGANDO
                lineas.append(
                    f"{ws.id:<10}{ws.ubicacion[:23]:<24}{ws.estado:<16}"
                    f"{(f'{ws.caudal:.1f}' if regando else '-'):>13}"
                    f"{(f'{ws.volumen:.1f}' if regando else '-'):>11}  "
                    f"{(ws.id_fo or '-') if regando else '-':<10}")
            if not self.ws:
                lineas.append("(no hay estaciones registradas)")
            lineas += ["=" * 86, ""]
        print("\n".join(lineas), flush=True)

    # =====================================================
    # SOCKETS: MONITORES
    # =====================================================

    def procesar_monitor(self, campos, conn, id_sesion, id_auth=None):
        """Devuelve (respuesta, id_sesion). id_sesion es la WS registrada en esta conexión;
        id_auth, la WS que se ha autenticado en ella (solo puede registrarse esa)."""
        codigo = campos[0]

        if codigo == "REG":
            if len(campos) < 3:
                return unir("KO", "FORMATO_INCORRECTO"), id_sesion
            id_ws, ubicacion = campos[1], campos[2] or "Sin ubicacion"
            if not ID_VALIDO.match(id_ws):
                return unir("KO", "ID_INVALIDO"), id_sesion
            if id_ws != id_auth:
                self.auditar(id_auth, "REGISTRO_MONITOR", "FALLO", f"intenta registrarse como {id_ws}", self._ip(conn))
                return unir("KO", "ID_NO_AUTENTICADO"), id_sesion
            with self.lock:
                if id_ws in self.conexiones and self.conexiones[id_ws] is not conn:
                    return unir("KO", "YA_CONECTADA"), id_sesion
                nueva = id_ws not in self.ws
                if nueva:
                    self.ws[id_ws] = Estacion(id_ws, ubicacion)
                ws = self.ws[id_ws]
                anterior = DESCONECTADA if nueva else ws.estado
                ws.ubicacion = ubicacion
                ws.conectada = True
                ws.averia = len(campos) > 3 and campos[3] == "KO"
                self.conexiones[id_ws] = conn
                self.evento(f"{'Alta' if nueva else 'Reconexión'} de {id_ws} en '{ubicacion}'")
                self.auditar(id_ws, "REGISTRO_MONITOR", "OK",
                             f"{'alta' if nueva else 'reconexión'} en '{ubicacion}', salud {'KO' if ws.averia else 'OK'}",
                             self._ip(conn))
                self.actualizar(ws, anterior)
                estado = ws.estado
            if ws.bloqueada:
                self.orden_engine(id_ws, "BLOQUEAR")  # por si el Engine se ha reiniciado
            return unir("OK", id_ws, estado), id_ws

        # El resto de peticiones exige haberse registrado antes en esta conexión
        if id_sesion is None:
            return unir("KO", "NO_REGISTRADA"), id_sesion
        if len(campos) < 2 or campos[1] != id_sesion:
            return unir("KO", "ID_NO_COINCIDE"), id_sesion

        if codigo == "VIVO":
            return unir("OK", id_sesion), id_sesion

        if codigo == "FUGA":
            with self.lock:
                ws = self.ws[id_sesion]
                anterior = ws.estado
                ws.averia = True
                self.evento(f"{id_sesion}: FUGA detectada por el Monitor")
                self.auditar(id_sesion, "FUGA", "ALERTA", "detectada por el Monitor", self._ip(conn))
                if ws.regando:
                    self.orden_engine(ws.id, "PARAR", motivo="FUGA")
                    self.terminar_riego(ws, "FUGA")
                self.actualizar(ws, anterior)
            return unir("OK", id_sesion), id_sesion

        if codigo == "RESUELTO":
            with self.lock:
                ws = self.ws[id_sesion]
                anterior = ws.estado
                ws.averia = False
                self.evento(f"{id_sesion}: avería resuelta")
                self.auditar(id_sesion, "FUGA_RESUELTA", "OK", "", self._ip(conn))
                self.actualizar(ws, anterior)
            return unir("OK", id_sesion), id_sesion

        return unir("KO", "PETICION_DESCONOCIDA"), id_sesion

    @staticmethod
    def _ip(conn):
        try:
            return conn.getpeername()[0]
        except OSError:
            return None

    def autenticar(self, msg, ip, estado):
        """Fase de autenticación de un Monitor (todavía sin cifrar).
        'estado' guarda lo de esta conexión. Devuelve (respuesta, canal_cifrado, cerrar)."""
        campos = separar(msg)
        if campos[0] == "AUTH" and len(campos) >= 2:
            id_ws = campos[1]
            manual = len(campos) > 2 and campos[2] == "MANUAL"
            if not ID_VALIDO.match(id_ws):
                self.auditar(id_ws[:30], "AUTENTICACION", "FALLO", "ID_INVALIDO", ip)
                return unir("KO", "ID_INVALIDO"), None, True
            if not self.claves.registrada(id_ws):
                self.evento(f"{id_ws} rechazada: no está registrada en el Registry")
                self.auditar(id_ws, "AUTENTICACION", "FALLO", "NO_REGISTRADA", ip)
                return unir("KO", "NO_REGISTRADA"), None, True
            _, revocada = self.claves.estado(id_ws)
            if revocada and not manual:
                self.auditar(id_ws, "AUTENTICACION", "FALLO", "CLAVES_REVOCADAS", ip)
                return unir("KO", "CLAVES_REVOCADAS"), None, True
            estado.update(id=id_ws, reto=seguridad.reto_nuevo(), manual=manual)
            return unir("RETO", estado["reto"]), None, False

        if campos[0] == "RESP" and len(campos) == 2 and estado.get("reto"):
            id_ws, reto = estado["id"], estado.pop("reto")      # cada reto vale una sola vez
            credencial = self.claves.credencial(id_ws)
            if credencial is None or not seguridad.prueba_valida(seguridad.prueba(credencial, reto, id_ws), campos[1]):
                self.evento(f"{id_ws}: autenticación FALLIDA (credencial incorrecta)")
                self.auditar(id_ws, "AUTENTICACION", "FALLO", "CREDENCIAL_INCORRECTA", ip)
                return unir("KO", "AUTH_FALLIDA"), None, True
            _, revocada = self.claves.estado(id_ws)
            if revocada:
                if not estado["manual"]:
                    return unir("KO", "CLAVES_REVOCADAS"), None, True
                self.restaurar_claves(id_ws, ip)
            version, _ = self.claves.estado(id_ws)
            canal = seguridad.CanalCifrado(self.claves.clave(id_ws), id_ws, "C")
            self.auditar(id_ws, "AUTENTICACION", "OK", f"versión de clave {version}", ip)
            return (unir("OK", version, seguridad.prueba(credencial, "CENTRAL", reto, id_ws, version)),
                    canal, False)

        return unir("KO", "AUTENTICACION_REQUERIDA"), None, True

    def atender_monitor(self, conn, addr):
        id_ws = None
        id_auth = None
        canal = None            # canal cifrado: None hasta que el Monitor se autentica
        estado_auth = {}
        ip = addr[0]
        log(f"Nueva conexión desde {addr}")
        try:
            conn.settimeout(TIMEOUT_MONITOR)
            if recibir_byte(conn) != ENQ:
                log(f"{addr} no envió ENQ, cierro la conexión")
                return
            conn.sendall(ACK)
            while True:
                try:
                    msg = recibir_mensaje(conn)
                except FinConversacion:
                    log(f"{id_ws or addr} cierra la conversación (EOT)")
                    break
                if msg is None:
                    log(f"Trama corrupta de {id_ws or addr}, enviado NACK")
                    continue

                if canal is None:
                    respuesta, canal, cerrar = self.autenticar(msg, ip, estado_auth)
                    if canal:
                        id_auth = estado_auth["id"]
                        log(f"{id_auth} autenticada. Desde ahora la comunicación va cifrada")
                    enviar_mensaje(conn, respuesta)
                    if cerrar:
                        break
                    continue

                partes = separar(msg)
                if partes[0] != "E" or len(partes) != 2:
                    self.auditar(id_auth, "MENSAJE_NO_CIFRADO", "FALLO", "se esperaba un mensaje cifrado", ip)
                    enviar_mensaje(conn, unir("KO", "CIFRADO_OBLIGATORIO"))
                    break
                try:
                    claro = canal.descifrar(partes[1])
                except seguridad.ErrorCanal as e:
                    log(f"Mensaje de {id_auth} rechazado: {e}. Cierro la conexión")
                    self.auditar(id_auth, "MENSAJE_NO_VALIDO", "ALERTA", str(e), ip)
                    break
                campos = separar(claro)
                if campos[0] != "VIVO":
                    log(f"Recibido de {id_ws or addr}: {campos}")
                respuesta, id_ws = self.procesar_monitor(campos, conn, id_ws, id_auth)
                enviar_mensaje(conn, unir("E", canal.cifrar(respuesta)))
        except socket.timeout:
            log(f"{id_ws or id_auth or addr} lleva {TIMEOUT_MONITOR} s sin dar señales")
        except (ConnectionError, OSError) as e:
            log(f"Conexión con {id_ws or addr} perdida: {e}")
        finally:
            conn.close()
            if id_ws:
                with self.lock:
                    if self.conexiones.get(id_ws) is conn:
                        del self.conexiones[id_ws]
                        ws = self.ws[id_ws]
                        anterior = ws.estado
                        ws.conectada = False
                        ws.reserva = None
                        if ws.regando:
                            self.orden_engine(ws.id, "PARAR", motivo="DESCONEXION")
                            self.terminar_riego(ws, "DESCONEXION")
                        self.actualizar(ws, anterior)

    # =====================================================
    # REVOCACIÓN DE CLAVES
    # =====================================================

    def revocar_claves(self, id_ws, origen="CENTRAL", ip=None):
        """Invalida las claves de una WS: se corta su conexión, queda FUERA_SERVICIO y su Monitor
        ya no puede reconectar solo; tiene que volver a autenticarse a mano (menú del Monitor)."""
        if not self.claves.registrada(id_ws):
            return False
        self.claves.revocar(id_ws)
        with self.lock:
            ws = self.ws.get(id_ws)
            conexion = self.conexiones.get(id_ws)
            if ws is not None:
                anterior = ws.estado
                ws.revocada = True
                if ws.regando:       # sin clave ya no podemos mandar la orden de parar: el Engine se detiene solo
                    self.terminar_riego(ws, "CLAVES_REVOCADAS")
                self.evento(f"{id_ws}: claves REVOCADAS por {origen}")
                self.actualizar(ws, anterior)
        self.auditar(origen, "REVOCAR_CLAVES", "OK", id_ws, ip or ip_local())
        if conexion is not None:
            try:
                conexion.shutdown(socket.SHUT_RDWR)   # despierta al hilo que atiende al Monitor
            except OSError:
                pass
        return True

    def expulsar_dadas_de_baja(self):
        """Si una WS conectada se ha dado de baja en el Registry, se le corta la conexión:
        al intentar volver, la autenticación fallará con NO_REGISTRADA."""
        with self.lock:
            conectadas = list(self.conexiones.items())
        for id_ws, conexion in conectadas:
            if not self.claves.registrada(id_ws):
                self.evento(f"{id_ws}: dada de baja en el Registry. Se corta su conexión")
                self.auditar(id_ws, "EXPULSION_BAJA", "ALERTA", "dada de baja en el Registry con la conexión abierta")
                try:
                    conexion.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def restaurar_claves(self, id_ws, ip=None):
        """El Monitor se ha autenticado a mano tras una revocación: recibe una clave nueva."""
        self.claves.rehabilitar(id_ws)
        with self.lock:
            ws = self.ws.get(id_ws)
            if ws is not None:
                anterior = ws.estado
                ws.revocada = False
                self.evento(f"{id_ws}: reautenticada, clave nueva en uso")
                self.actualizar(ws, anterior)
        self.auditar(id_ws, "RESTAURAR_CLAVES", "OK", "reautenticación manual del Monitor", ip)

    def servidor_sockets(self):
        servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        servidor.bind(("0.0.0.0", self.puerto))
        servidor.listen()
        servidor.settimeout(1)  # para que Ctrl+C funcione en Windows
        log(f"Escuchando Monitores en el puerto {self.puerto}")
        try:
            while True:
                try:
                    conn, addr = servidor.accept()
                except socket.timeout:
                    continue
                threading.Thread(target=self.atender_monitor, args=(conn, addr), daemon=True).start()
        finally:
            servidor.close()

    # =====================================================
    # KAFKA: SOLICITUDES DE RIEGO
    # =====================================================

    def procesar_solicitud(self, msg):
        id_fo = msg.get("id_fo")
        id_ws = msg.get("id_ws")
        origen = msg.get("origen", "FO")
        duracion = msg.get("duracion")
        ip = msg.get("ip") or (ip_local() if origen == "CENTRAL" else None)
        self.evento(f"Solicitud de riego de {id_fo} ({origen}) en {id_ws}"
                    f" ({f'{duracion} s' if duracion else 'sin límite'})")
        self.auditar(id_fo, "SOLICITUD_RIEGO", "OK",
                     f"ws={id_ws} duracion={duracion or 'sin límite'} origen={origen}", ip)
        self.responder_fo(id_fo, "INFO", id_ws, texto="Solicitud recibida por CENTRAL. Comprobando la estación...")

        def denegar(motivo):
            self.evento(f"Solicitud de {id_fo} en {id_ws} DENEGADA: {motivo}")
            self.auditar(id_fo, "SOLICITUD_RIEGO", "DENEGADA", f"ws={id_ws} motivo={motivo}", ip)
            self.responder_fo(id_fo, "DENEGADO", id_ws, motivo=motivo)

        if origen == "FO" and not self.db.operador_existe(id_fo):
            return denegar("OPERADOR_NO_REGISTRADO")
        with self.lock:
            ws = self.ws.get(id_ws)
            if ws is None:
                return denegar("WS_NO_REGISTRADA")
            if ws.estado != DISPONIBLE:
                return denegar(f"WS_{ws.estado}")
            if ws.reserva:
                return denegar("WS_OCUPADA")
            ws.reserva = (id_fo, time.time())
        self.responder_fo(id_fo, "INFO", id_ws,
                          texto=f"{id_ws} disponible. Pidiendo a la estación que abra la electroválvula...")
        self.orden_engine(id_ws, "REGAR", id_fo=id_fo, duracion=duracion)

    def procesar_registro(self, msg):
        """Un operador pide darse de alta (REGISTRO). Solo se admiten IDs con formato válido."""
        id_fo = msg.get("id_fo")
        if not isinstance(id_fo, str) or not ID_VALIDO.match(id_fo):
            self.evento(f"Registro de operador rechazado: ID no válido ({id_fo!r})")
            self.responder_fo(id_fo if isinstance(id_fo, str) else None,
                              "REGISTRO_KO", None, motivo="OPERADOR_ID_INVALIDO")
            return
        nuevo = not self.db.operador_existe(id_fo)
        self.auditar(id_fo, "REGISTRO_OPERADOR", "OK", "alta nueva" if nuevo else "ya registrado", msg.get("ip"))
        if nuevo:
            self.db.alta_operador(id_fo)
            self.evento(f"Alta del operador {id_fo} (registro desde su aplicación)")
        else:
            self.evento(f"El operador {id_fo} ya estaba registrado")
        self.responder_fo(id_fo, "REGISTRO_OK", None, nuevo=nuevo)

    def procesar_parada(self, msg):
        """Un operador pide detener el riego que él mismo tiene en curso (PARAR_RIEGO)."""
        id_fo, id_ws = msg.get("id_fo"), msg.get("id_ws")
        with self.lock:
            ws = self.ws.get(id_ws)
            if ws is None or not ws.regando:
                aviso = f"No hay ningún riego en curso en {id_ws}"
            elif ws.id_fo != id_fo:
                aviso = f"El riego de {id_ws} lo pidió {ws.id_fo}: solo él puede detenerlo"
            else:
                aviso = None
                self.evento(f"El operador {id_fo} detiene el riego de {id_ws}")
                self.auditar(id_fo, "PARAR_RIEGO", "OK", f"ws={id_ws}", msg.get("ip"))
                self.orden_engine(id_ws, "PARAR", motivo="FINALIZADO_EN_WS", id_fo=id_fo)
        if aviso:
            self.evento(f"Parada de {id_fo} en {id_ws} no aplicada: {aviso}")
            self.responder_fo(id_fo, "AVISO", id_ws, texto=aviso)
        else:
            self.responder_fo(id_fo, "AVISO", id_ws, texto="Parada enviada a la estación. Cerrando la electroválvula...")

    def bucle_solicitudes(self):
        # Sin grupo: si la Central estaba caída, esas solicitudes ya han caducado
        # (el operador las ha dado por fallidas por timeout), así que no se reprocesan.
        consumidor = crear_consumidor(self.broker, TOPIC_SOLICITUDES)
        log("Escuchando solicitudes de riego (Kafka)")
        for _, msg in mensajes(consumidor):
            if msg["tipo"] == "CIFRADO":      # petición de riego manual hecha desde una estación
                msg = self.abrir_kafka(msg, self.enlace_solicitudes, "solicitudes")
                if msg is None:
                    continue
            if msg["tipo"] in ("SOLICITUD", "REGISTRO", "PARAR_RIEGO"):
                try:
                    if msg["tipo"] == "SOLICITUD":
                        self.procesar_solicitud(msg)
                    elif msg["tipo"] == "PARAR_RIEGO":
                        self.procesar_parada(msg)
                    else:
                        self.procesar_registro(msg)
                except Exception as e:  # un mensaje raro no debe tumbar la Central
                    log(f"Error procesando solicitud {msg}: {e}")

    # =====================================================
    # KAFKA: TELEMETRÍA DE LOS ENGINES
    # =====================================================

    def terminar_riego(self, ws, motivo, volumen=None, duracion=None):
        """Cierra el riego en curso (llamar con self.lock tomado)."""
        if volumen is None:
            volumen = ws.volumen
        if duracion is None:
            duracion = time.time() - (ws.inicio_riego or time.time())
        exito = motivo in FINALES_CORRECTOS
        self.auditar(ws.id, "FIN_RIEGO", "OK" if exito else "ALERTA",
                     f"operador={ws.id_fo} motivo={motivo} volumen={volumen:.1f} L duracion={duracion:.0f} s")
        self.evento(f"{ws.id}: riego de {ws.id_fo} terminado ({motivo}). "
                    f"{volumen:.1f} L en {duracion:.0f} s")
        self.db.guardar_riego(ws.id, ws.id_fo,
                              time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ws.inicio_riego or time.time())),
                              volumen, duracion, motivo)
        self.responder_fo(ws.id_fo, "FIN", ws.id, motivo=motivo, exito=exito,
                          volumen=round(volumen, 2), duracion=round(duracion, 1))
        ws.regando = False
        ws.caudal = 0.0

    def procesar_telemetria(self, msg):
        id_ws = msg.get("id_ws")
        tipo = msg["tipo"]
        with self.lock:
            ws = self.ws.get(id_ws)
            if ws is None:
                return
            anterior = ws.estado

            if tipo == "INICIO":
                ws.reserva = None
                ws.regando = True
                ws.id_fo = msg.get("id_fo")
                ws.volumen = ws.caudal = 0.0
                ws.inicio_riego = ws.ultima_telemetria = time.time()
                self.evento(f"{id_ws}: electroválvula abierta, riego de {ws.id_fo} iniciado")
                self.responder_fo(ws.id_fo, "AUTORIZADO", id_ws,
                                  texto=f"Riego autorizado. {id_ws} ha abierto la electroválvula")

            elif tipo == "RECHAZO":
                id_fo = ws.reserva[0] if ws.reserva else msg.get("id_fo")
                ws.reserva = None
                self.evento(f"{id_ws} rechaza el riego de {id_fo}: {msg.get('motivo')}")
                self.responder_fo(id_fo, "DENEGADO", id_ws, motivo=f"WS_RECHAZA_{msg.get('motivo')}")

            elif tipo == "RIEGO":
                if not ws.regando:
                    # La Central se ha reiniciado a mitad de un riego: lo recuperamos
                    ws.regando = True
                    ws.id_fo = msg.get("id_fo")
                    ws.inicio_riego = time.time() - msg.get("segundos", 0)
                ws.caudal = msg.get("caudal", 0.0)
                ws.volumen = msg.get("volumen", 0.0)
                ws.ultima_telemetria = time.time()
                self.responder_fo(ws.id_fo, "RIEGO", id_ws, caudal=ws.caudal,
                                  volumen=ws.volumen, segundos=msg.get("segundos"))

            elif tipo == "FIN":
                if msg.get("motivo") == "FUGA":
                    ws.averia = True  # el sensor está en el Engine: no esperamos al Monitor
                if ws.regando:
                    self.terminar_riego(ws, msg.get("motivo", "DESCONOCIDO"),
                                        msg.get("volumen"), msg.get("segundos"))
                else:
                    log(f"{id_ws}: FIN de un riego ya cerrado ({msg.get('motivo')})")

            self.actualizar(ws, anterior)

    def bucle_telemetria(self):
        # Con grupo: tras un reinicio se lee lo que mandaron los Engines mientras
        # tanto, para no perder ningún FIN y reconstruir los riegos en curso.
        consumidor = crear_consumidor(self.broker, TOPIC_TELEMETRIA, grupo="wm-central")
        log("Escuchando telemetría de los Engines (Kafka)")
        for _, msg in mensajes(consumidor):
            try:
                msg = self.abrir_kafka(msg, self.enlace_telemetria, "telemetria")
                if msg is not None:
                    self.procesar_telemetria(msg)
            except Exception as e:
                log(f"Error procesando telemetría {msg}: {e}")

    # =====================================================
    # VIGILANCIA PERIÓDICA
    # =====================================================

    def vigilancia(self):
        ultimo_estado_red = 0
        ultima_baja = 0
        while True:
            time.sleep(1)
            ahora = time.time()
            if ahora - ultima_baja >= 5:
                ultima_baja = ahora
                self.expulsar_dadas_de_baja()
            with self.lock:
                for ws in self.ws.values():
                    if ws.reserva and ahora - ws.reserva[1] > TIMEOUT_AUTORIZACION:
                        id_fo = ws.reserva[0]
                        ws.reserva = None
                        self.evento(f"{ws.id} no ha respondido a la orden de riego de {id_fo}")
                        self.responder_fo(id_fo, "DENEGADO", ws.id, motivo="LA_WS_NO_RESPONDE")
                    if ws.regando and ahora - ws.ultima_telemetria > TIMEOUT_TELEMETRIA:
                        anterior = ws.estado
                        self.orden_engine(ws.id, "PARAR", motivo="SIN_TELEMETRIA")
                        self.terminar_riego(ws, "SIN_TELEMETRIA")
                        self.actualizar(ws, anterior)
            if ahora - ultimo_estado_red >= PERIODO_ESTADO_RED:
                ultimo_estado_red = ahora
                self.publicar_estado_red()

    # =====================================================
    # MENÚ DE LA CENTRAL (punto 11)
    # =====================================================

    def objetivos(self, texto):
        with self.lock:
            if texto in ("*", "todas", "TODAS"):
                return sorted(self.ws)
            if texto in self.ws:
                return [texto]
        print(f"No existe la WS '{texto}'")
        return []

    def bloquear(self, id_ws):
        with self.lock:
            ws = self.ws[id_ws]
            anterior = ws.estado
            ws.bloqueada = True
            if ws.regando:
                self.orden_engine(id_ws, "PARAR", motivo="BLOQUEO")
                self.terminar_riego(ws, "BLOQUEO")
            self.evento(f"{id_ws}: bloqueada por CENTRAL (Fuera de Servicio)")
            self.auditar("CENTRAL", "BLOQUEAR_WS", "OK", id_ws, ip_local())
            self.actualizar(ws, anterior)
        self.orden_engine(id_ws, "BLOQUEAR")

    def activar(self, id_ws):
        with self.lock:
            ws = self.ws[id_ws]
            anterior = ws.estado
            ws.bloqueada = False
            self.evento(f"{id_ws}: activada por CENTRAL")
            self.auditar("CENTRAL", "ACTIVAR_WS", "OK", id_ws, ip_local())
            self.actualizar(ws, anterior)
        self.orden_engine(id_ws, "ACTIVAR")

    def simular_fuga(self, id_ws):
        """Pide al Engine de la WS que simule una fuga (como la tecla K de su consola).
        La fuga la detecta y notifica el Monitor, como siempre: la Central solo da la orden."""
        self.auditar("CENTRAL", "SIMULAR_FUGA", "OK", id_ws, ip_local())
        self.evento(f"{id_ws}: la CENTRAL pide simular una fuga")
        self.orden_engine(id_ws, "SIMULAR_FUGA")

    def resolver_fuga(self, id_ws):
        """Pide al Engine que deje de simular la fuga (como la tecla O)."""
        self.auditar("CENTRAL", "RESOLVER_FUGA_MANUAL", "OK", id_ws, ip_local())
        self.evento(f"{id_ws}: la CENTRAL pide resolver la fuga")
        self.orden_engine(id_ws, "RESOLVER_FUGA")

    # =====================================================
    # ALERTAS DE CLIMA (Release 2, punto 1): las avisa WM_W a través de API_Central
    # =====================================================

    def aplicar_alerta_clima(self, id_ws, motivo, detalle="", ip=None):
        """WM_W avisa de mal clima (HELADA o LLUVIA) en una WS: queda fuera de servicio.
        Si está regando, el riego sigue y la WS pasa a FUERA_SERVICIO al terminar
        (lo decide la propiedad Estacion.estado). Devuelve False si la WS no existe."""
        with self.lock:
            ws = self.ws.get(id_ws)
            if ws is None:
                self.evento(f"Alerta de clima para {id_ws} rechazada: la Central no conoce esa WS")
                self.auditar("WM_W", "ALERTA_CLIMA", "FALLO", f"ws={id_ws} desconocida motivo={motivo}", ip)
                return False
            anterior = ws.estado
            ws.alerta_clima = motivo
            self.evento(f"{id_ws}: alerta de clima {motivo} ({detalle})" +
                        (". Sigue regando: quedará Fuera de Servicio al terminar" if ws.regando else ""))
            self.auditar("WM_W", "ALERTA_CLIMA", "ALERTA", f"ws={id_ws} motivo={motivo} {detalle}".strip(), ip)
            self.actualizar(ws, anterior)
            return True

    def cancelar_alerta_clima(self, id_ws, ip=None):
        """WM_W avisa de que el clima vuelve a ser favorable: se quita la alerta y la WS
        vuelve a su estado normal (DISPONIBLE, salvo que esté bloqueada, en fuga...).
        Devuelve False si la WS no existe."""
        with self.lock:
            ws = self.ws.get(id_ws)
            if ws is None:
                self.evento(f"Cancelación de alerta para {id_ws} rechazada: la Central no conoce esa WS")
                self.auditar("WM_W", "ALERTA_CLIMA_FIN", "FALLO", f"ws={id_ws} desconocida", ip)
                return False
            if ws.alerta_clima is None:
                # Ya estaba sin alerta: no cambia nada, pero se deja constancia
                self.auditar("WM_W", "ALERTA_CLIMA_FIN", "OK", f"ws={id_ws} no tenía alerta activa", ip)
                return True
            anterior = ws.estado
            motivo = ws.alerta_clima
            ws.alerta_clima = None
            self.evento(f"{id_ws}: fin de la alerta de clima {motivo}")
            self.auditar("WM_W", "ALERTA_CLIMA_FIN", "OK", f"ws={id_ws} motivo_anterior={motivo}", ip)
            self.actualizar(ws, anterior)
            return True

    def bucle_avisos_clima(self):
        """Cada PERIODO_AVISOS_CLIMA segundos mira si API_Central ha dejado avisos de clima
        en la tabla avisos_clima y los aplica en orden. Así la Central se entera de las
        alertas de WM_W sin que API_Central tenga que hablar directamente con ella."""
        while True:
            try:
                for aviso in self.db.avisos_clima_pendientes():
                    if aviso["tipo"] == "ALERTA":
                        self.aplicar_alerta_clima(aviso["id_ws"], aviso["motivo"],
                                                  aviso["detalle"] or "", aviso["ip"])
                    elif aviso["tipo"] == "CANCELACION":
                        self.cancelar_alerta_clima(aviso["id_ws"], aviso["ip"])
                    else:
                        self.auditar("API_CENTRAL", "AVISO_CLIMA", "FALLO",
                                     f"tipo desconocido '{aviso['tipo']}' para {aviso['id_ws']}", aviso["ip"])
                    # Se marca aunque se haya rechazado: así no se repite en cada vuelta
                    self.db.marcar_aviso_clima(aviso["id"])
            except Exception as e:      # un fallo leyendo la BD no debe parar el hilo
                log(f"Error leyendo avisos de clima: {e}")
            time.sleep(PERIODO_AVISOS_CLIMA)

    def menu(self):
        ayuda = ("Comandos:  r <ws|*> [segundos]  iniciar riego  |  b <ws|*>  bloquear  |  "
                 "a <ws|*>  activar\n           f <ws|*>  simular fuga  |  s <ws|*>  resolver fuga  |  "
                 "x <ws>  revocar claves\n           o <id>  alta de operador  |  "
                 "l  listar operadores  |  p  panel  |  h  ayuda")
        print(ayuda, flush=True)
        while True:
            try:
                linea = input().strip()
            except EOFError:
                log("Sin consola interactiva: menú desactivado")
                return
            if not linea:
                continue
            partes = linea.split()
            cmd = partes[0].lower()
            if cmd == "p":
                self.mostrar_panel()
            elif cmd == "h":
                print(ayuda)
            elif cmd == "l":
                print("Operadores registrados:", ", ".join(self.db.operadores()))
            elif cmd == "o" and len(partes) == 2:
                if ID_VALIDO.match(partes[1]):
                    self.db.alta_operador(partes[1])
                    self.evento(f"Alta del operador {partes[1]}")
                else:
                    print("ID de operador no válido")
            elif cmd == "x" and len(partes) == 2:
                if not self.revocar_claves(partes[1]):
                    print(f"La WS '{partes[1]}' no está registrada")
            elif cmd in ("f", "s") and len(partes) >= 2:
                for id_ws in self.objetivos(partes[1]):
                    if cmd == "f":
                        self.simular_fuga(id_ws)
                    else:
                        self.resolver_fuga(id_ws)
            elif cmd in ("r", "b", "a") and len(partes) >= 2:
                for id_ws in self.objetivos(partes[1]):
                    if cmd == "r":
                        duracion = int(partes[2]) if len(partes) > 2 and partes[2].isdigit() else None
                        self.procesar_solicitud({"id_fo": "CENTRAL", "id_ws": id_ws,
                                                 "origen": "CENTRAL", "duracion": duracion})
                    elif cmd == "b":
                        self.bloquear(id_ws)
                    else:
                        self.activar(id_ws)
            else:
                print("Comando no reconocido ('h' para ayuda)")

    # =====================================================
    # ARRANQUE
    # =====================================================

    def run(self):
        log(f"Arrancando. Broker: {self.broker}")
        self.mostrar_panel()
        # Los sockets primero: los Monitores pueden registrarse aunque Kafka tarde
        threading.Thread(target=self.servidor_sockets, daemon=True).start()
        # Avisos de clima (WM_W -> API_Central -> BD): no necesitan Kafka
        threading.Thread(target=self.bucle_avisos_clima, daemon=True).start()
        asegurar_topics(self.broker)
        self.productor = crear_productor(self.broker)
        log("Conectada a Kafka")
        threading.Thread(target=self.bucle_solicitudes, daemon=True).start()
        threading.Thread(target=self.bucle_telemetria, daemon=True).start()
        threading.Thread(target=self.vigilancia, daemon=True).start()
        threading.Thread(target=self.menu, daemon=True).start()

        import central_web
        central_web.arrancar(self)

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            log("Apagando Central")


def main():
    parser = argparse.ArgumentParser(description="WM_Central")
    parser.add_argument("puerto", type=int, help="Puerto de escucha para los Monitores")
    parser.add_argument("broker", help="IP:puerto del broker Kafka")
    parser.add_argument("--db", default="wm.db", help="Fichero SQLite (por defecto wm.db)")
    args = parser.parse_args()
    Central(args.puerto, args.broker, args.db).run()


if __name__ == "__main__":
    main()