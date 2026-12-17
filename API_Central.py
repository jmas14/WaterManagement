"""
API_Central - API REST de la Central (Release 2).

Uso: python API_Central.py [--puerto 8090] [--db wm.db]

La API es un proceso aparte que comparte la base de datos (wm.db) con la Central. NO habla con la
Central directamente:
  - ESCRIBE los avisos de clima de WM_W como filas nuevas en la tabla avisos_clima; la Central las
    revisa cada segundo (bucle_avisos_clima) y las aplica en orden.
  - LEE el estado de la red (estaciones, riegos, operarios, eventos, alertas) que la Central guarda
    en la BD, para que el Front lo pinte.

Lectura (GET, abierta; es lo que consume el Front):
  /api/estado           todo junto: lo que pinta el Front cada segundo
  /api/ws               estaciones          /api/ws/<id>   una estación
  /api/operarios        operarios y el riego que tiene cada uno
  /api/riegos[?n=50]    historial de riegos terminados
  /api/eventos[?n=30]   últimos eventos de la Central
  /api/alertas          alertas de clima activas y últimos avisos de WM_W

Escritura (la usa WM_W; pide la cabecera X-API-Key si la API se arrancó con la variable WM_API_KEY):
  PUT    /api/alertas/<id_ws>   {"motivo": "HELADA"|"LLUVIA", "ciudad": "...", "temp": -4.8}
                                -> 202: alerta registrada (la Central la aplicará)
  DELETE /api/alertas/<id_ws>   -> 202: cancelación registrada
  PUT    /api/clima/<id_ws>     {"ciudad": "...", "temp": 14.2, "clima": "Clouds"}
                                -> 202: último clima medido (WM_W lo manda cada pocos segundos). Se guarda
                                solo en memoria y caduca a los CADUCIDAD_CLIMA segundos sin renovarse.
                                /api/estado y /api/clima lo devuelven para que el Front lo muestre.

Códigos: 200 correcto, 202 aviso aceptado, 400 datos mal formados, 401 falta la clave o es incorrecta,
404 ruta o WS desconocida, 405 método no permitido, 413 cuerpo demasiado grande, 503 la Central aún
no ha creado la BD. Los intentos con clave incorrecta y los avisos aceptados se anotan en la auditoría.
"""

import argparse
import hmac
import json
import os
import re
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

try:                     # la auditoría usa 'cryptography' (ya está en la imagen de Docker)
    import seguridad
except ImportError:
    seguridad = None

PUERTO_POR_DEFECTO = 8090
MAX_CUERPO = 65536                                   # bytes: nadie necesita mandar más a esta API
ID_VALIDO = re.compile(r"^[A-Za-z0-9_-]{1,20}$")   # mismo formato de ID que usa la Central
MOTIVOS = {"HELADA", "LLUVIA"}                       # los que decide motivo_alerta() en WM_W
CADUCIDAD_CLIMA = 120                                # segundos: si WM_W deja de avisar, el clima deja de mostrarse


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] [API_CENTRAL] {msg}", flush=True)


class ErrorApi(Exception):
    def __init__(self, codigo, mensaje):
        super().__init__(mensaje)
        self.codigo = codigo
        self.mensaje = mensaje


class Avisos:
    """Escribe los avisos de clima en la tabla avisos_clima de la BD compartida."""

    def __init__(self, ruta_db):
        # timeout: si la Central o el Registry están escribiendo, espera en vez de fallar
        self.conn = sqlite3.connect(ruta_db, check_same_thread=False, timeout=10)
        self.lock = threading.Lock()
        with self.lock, self.conn:
            # La misma tabla que crea la Central: así no importa cuál de los dos arranca antes
            self.conn.execute("""
                CREATE TABLE IF NOT EXISTS avisos_clima (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    id_ws TEXT NOT NULL,
                    tipo TEXT NOT NULL,
                    motivo TEXT,
                    detalle TEXT,
                    ip TEXT,
                    procesado INTEGER NOT NULL DEFAULT 0
                )
            """)
        self.auditoria = None
        if seguridad is not None:
            try:
                self.auditoria = seguridad.Auditoria(self.conn, self.lock, ruta_db + ".auditoria.jsonl")
            except Exception as e:
                log(f"Sin auditoría: {e}")

    def guardar(self, id_ws, tipo, motivo=None, detalle=None, ip=None):
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT INTO avisos_clima (ts, id_ws, tipo, motivo, detalle, ip) VALUES (?, ?, ?, ?, ?, ?)",
                (time.strftime("%Y-%m-%d %H:%M:%S"), id_ws, tipo, motivo, detalle, ip))

    def auditar(self, accion, resultado, detalle, ip):
        if self.auditoria is not None:
            try:
                self.auditoria.registrar("API_CENTRAL", accion, resultado, detalle, ip)
            except Exception as e:      # auditar nunca debe tumbar la API
                log(f"No se pudo auditar {accion}: {e}")


class Climas:
    """Último clima medido por WM_W en cada WS. Solo vive en memoria: es un dato que se renueva cada
    pocos segundos, no hace falta guardarlo en la BD."""

    def __init__(self):
        self._lock = threading.Lock()
        self._datos = {}      # id_ws -> (ciudad, temp, clima, momento)

    def poner(self, id_ws, ciudad, temp, clima):
        with self._lock:
            self._datos[id_ws] = (ciudad, temp, clima, time.time())

    def todas(self):
        """{id_ws: {ciudad, temp, clima, hace_s}} sin las que han caducado."""
        ahora = time.time()
        with self._lock:
            return {i: {"ciudad": c, "temp": t, "clima": cl, "hace_s": int(ahora - m)}
                    for i, (c, t, cl, m) in self._datos.items() if ahora - m <= CADUCIDAD_CLIMA}


class Lector:
    """Lee el estado de la red de la BD que escribe la Central. Solo lectura: abre la BD en modo 'ro'."""

    def __init__(self, ruta_db):
        self.uri = Path(ruta_db).resolve().as_uri() + "?mode=ro"

    def _filas(self, sql, args=(), tolerante=False):
        try:
            con = sqlite3.connect(self.uri, uri=True, timeout=5)
        except sqlite3.OperationalError:
            raise ErrorApi(503, "La Central todavía no ha creado la base de datos")
        con.row_factory = sqlite3.Row
        try:
            return [dict(f) for f in con.execute(sql, args)]
        except sqlite3.OperationalError:
            if tolerante:             # tabla o columna que aún no existe (BD de antes de la Release 2)
                return []
            raise ErrorApi(503, "La Central todavía no ha preparado la base de datos")
        finally:
            con.close()

    def estaciones(self):
        try:
            filas = self._filas("SELECT id, ubicacion, estado, bloqueada, caudal, volumen, id_fo, actualizado,"
                                " alerta_clima FROM estaciones ORDER BY id")
        except ErrorApi:
            filas = self._filas("SELECT id, ubicacion, estado, bloqueada, caudal, volumen, id_fo, actualizado,"
                                " NULL AS alerta_clima FROM estaciones ORDER BY id")
        revocadas = {f["id"] for f in self._filas("SELECT id FROM claves_ws WHERE revocada=1", tolerante=True)}
        return [{"id": f["id"], "ubicacion": f["ubicacion"], "estado": f["estado"],
                 "caudal": f["caudal"], "volumen": f["volumen"],
                 "id_fo": f["id_fo"] if f["estado"] == "REGANDO" else None,
                 "bloqueada": bool(f["bloqueada"]), "alerta_clima": f["alerta_clima"],
                 "claves_revocadas": f["id"] in revocadas, "actualizado": f["actualizado"]}
                for f in filas]

    def operarios(self):
        regando = {e["id_fo"]: e for e in self.estaciones() if e["estado"] == "REGANDO" and e["id_fo"]}
        return [{"id": f["id"], "riego": ({"ws": regando[f["id"]]["id"], "volumen": regando[f["id"]]["volumen"]}
                                          if f["id"] in regando else None)}
                for f in self._filas("SELECT id FROM operadores ORDER BY id")]

    def riegos(self, n=50):
        return self._filas("SELECT id_ws, id_fo, inicio, fin, volumen, duracion, motivo FROM riegos "
                           "ORDER BY id DESC LIMIT ?", (n,))

    def eventos(self, n=30):
        return [{"hora": str(f["ts"])[11:], "texto": f["texto"]}
                for f in self._filas("SELECT ts, texto FROM eventos ORDER BY id DESC LIMIT ?", (n,))]

    def alertas(self, n=15):
        avisos = self._filas("SELECT ts, id_ws, tipo, motivo, detalle FROM avisos_clima "
                             "ORDER BY id DESC LIMIT 200", tolerante=True)
        activas = []
        for e in self.estaciones():
            if e["alerta_clima"]:
                ultimo = next((a for a in avisos if a["id_ws"] == e["id"] and a["tipo"] == "ALERTA"), None)
                activas.append({"ws": e["id"], "motivo": e["alerta_clima"],
                                "detalle": ultimo["detalle"] if ultimo else None,
                                "desde": ultimo["ts"] if ultimo else None})
        mensajes = [{"hora": str(a["ts"])[11:],
                     "texto": (f"Alerta {a['motivo']} en {a['id_ws']} ({a['detalle']})" if a["tipo"] == "ALERTA"
                               else f"Fin de la alerta en {a['id_ws']}")}
                    for a in avisos[:n]]
        return {"activas": activas, "mensajes": mensajes}

    def estado(self):
        return {"estaciones": self.estaciones(), "operarios": self.operarios(), "eventos": self.eventos(),
                "alertas": self.alertas(), "hora": time.strftime("%H:%M:%S")}


def _entero(texto, defecto, minimo, maximo):
    try:
        return max(minimo, min(maximo, int(texto)))
    except (TypeError, ValueError):
        return defecto


def crear_manejador(avisos, lector, clave_api, climas=None):
    climas = climas if climas is not None else Climas()

    class Manejador(BaseHTTPRequestHandler):
        server_version = "API_Central"
        timeout = 10                      # un cliente que se queda mudo no retiene el hilo para siempre

        def log_message(self, formato, *args):
            pass                          # sin el log por defecto de http.server

        def _responder(self, codigo, datos):
            cuerpo = json.dumps(datos, ensure_ascii=False).encode("utf-8")
            self.send_response(codigo)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(cuerpo)))
            self.send_header("Access-Control-Allow-Origin", "*")      # el Front se sirve desde otro puerto
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(cuerpo)

        def _id_ws(self):
            """Devuelve el <id_ws> de /api/alertas/<id_ws>, o None si la ruta no es esa."""
            partes = self.path.split("?")[0].strip("/").split("/")
            if len(partes) == 3 and partes[0] == "api" and partes[1] == "alertas":
                return partes[2]
            return None

        def _id_clima(self):
            """Devuelve el <id_ws> de /api/clima/<id_ws>, o None si la ruta no es esa."""
            partes = self.path.split("?")[0].strip("/").split("/")
            if len(partes) == 3 and partes[0] == "api" and partes[1] == "clima":
                return partes[2]
            return None

        def _poner_clima(self):
            """WM_W manda el último clima medido de una WS (se muestra en el Front)."""
            try:
                id_ws = self._id_clima()
                if not self._autorizado():
                    return self._responder(401, {"error": "Falta la cabecera X-API-Key o no es correcta"})
                if not ID_VALIDO.match(id_ws):
                    raise ErrorApi(400, "ID de WS no válido")
                datos = self._leer_cuerpo()
                if not isinstance(datos, dict):
                    raise ErrorApi(400, "El cuerpo debe ser un objeto JSON")
                temp = datos.get("temp")
                if isinstance(temp, bool) or not isinstance(temp, (int, float)) or not -90 <= temp <= 70:
                    raise ErrorApi(400, "temp debe ser un número entre -90 y 70")
                climas.poner(id_ws, str(datos.get("ciudad", "?"))[:40], float(temp), str(datos.get("clima", "?"))[:30])
                self._responder(202, {"id_ws": id_ws, "aviso": "CLIMA"})
            except ErrorApi as e:
                self._responder(e.codigo, {"error": e.mensaje})

        def _autorizado(self):
            """Las escrituras piden X-API-Key si la API se arrancó con clave (compara en tiempo constante)."""
            if not clave_api:
                return True
            if hmac.compare_digest(self.headers.get("X-API-Key", "").encode("utf-8"), clave_api.encode("utf-8")):
                return True
            ip = self.client_address[0]
            log(f"401: {self.command} {self.path} desde {ip} con clave incorrecta o sin ella")
            avisos.auditar("ACCESO_NO_AUTORIZADO", "FALLO", f"{self.command} {self.path.split('?')[0]}", ip)
            return False

        def _leer_cuerpo(self):
            try:
                largo = int(self.headers.get("Content-Length", 0))
            except ValueError:
                raise ErrorApi(400, "Content-Length no válido")
            if largo < 0:
                raise ErrorApi(400, "Content-Length no válido")
            if largo > MAX_CUERPO:
                raise ErrorApi(413, f"El cuerpo no puede pasar de {MAX_CUERPO} bytes")
            try:
                return json.loads(self.rfile.read(largo) or b"{}")
            except (ValueError, UnicodeDecodeError):
                raise ErrorApi(400, "El cuerpo debe ser JSON")

        def do_OPTIONS(self):             # petición previa de CORS del navegador
            self.send_response(204)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, PUT, DELETE, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-API-Key")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_PUT(self):
            """WM_W avisa de una alerta de clima en una WS."""
            if self._id_clima() is not None:
                return self._poner_clima()
            try:
                id_ws = self._id_ws()
                if id_ws is None:
                    raise ErrorApi(404, "Ruta desconocida")
                if not self._autorizado():
                    return self._responder(401, {"error": "Falta la cabecera X-API-Key o no es correcta"})
                if not ID_VALIDO.match(id_ws):
                    raise ErrorApi(400, "ID de WS no válido")
                datos = self._leer_cuerpo()
                if not isinstance(datos, dict):
                    raise ErrorApi(400, "El cuerpo debe ser un objeto JSON")
                motivo = str(datos.get("motivo", "")).upper()
                if motivo not in MOTIVOS:
                    raise ErrorApi(400, f"motivo debe ser uno de {sorted(MOTIVOS)}")
                detalle = f"{str(datos.get('ciudad', '?'))[:40]}, {str(datos.get('temp', '?'))[:8]} C"
                ip = self.client_address[0]
                avisos.guardar(id_ws, "ALERTA", motivo, detalle, ip)
                log(f"Alerta {motivo} en {id_ws} ({detalle}) desde {ip}")
                self._responder(202, {"id_ws": id_ws, "aviso": "ALERTA", "motivo": motivo})
            except ErrorApi as e:
                self._responder(e.codigo, {"error": e.mensaje})

        def do_DELETE(self):
            """WM_W avisa de que el clima de una WS vuelve a ser favorable."""
            try:
                id_ws = self._id_ws()
                if id_ws is None:
                    raise ErrorApi(404, "Ruta desconocida")
                if not self._autorizado():
                    return self._responder(401, {"error": "Falta la cabecera X-API-Key o no es correcta"})
                if not ID_VALIDO.match(id_ws):
                    raise ErrorApi(400, "ID de WS no válido")
                ip = self.client_address[0]
                avisos.guardar(id_ws, "CANCELACION", ip=ip)
                log(f"Fin de la alerta en {id_ws} desde {ip}")
                self._responder(202, {"id_ws": id_ws, "aviso": "CANCELACION"})
            except ErrorApi as e:
                self._responder(e.codigo, {"error": e.mensaje})

        def do_GET(self):
            url = urlparse(self.path)
            consulta = parse_qs(url.query)
            ruta = url.path.rstrip("/") or "/"
            try:
                if ruta == "/api/estado":
                    return self._responder(200, dict(lector.estado(), clima=climas.todas()))
                if ruta == "/api/clima":
                    return self._responder(200, climas.todas())
                if ruta == "/api/ws":
                    return self._responder(200, lector.estaciones())
                if ruta.startswith("/api/ws/"):
                    id_ws = ruta[len("/api/ws/"):]
                    for e in lector.estaciones():
                        if e["id"] == id_ws:
                            return self._responder(200, e)
                    raise ErrorApi(404, f"La estación {id_ws} no existe")
                if ruta == "/api/operarios":
                    return self._responder(200, lector.operarios())
                if ruta == "/api/riegos":
                    return self._responder(200, lector.riegos(_entero(consulta.get("n", [None])[0], 50, 1, 500)))
                if ruta == "/api/eventos":
                    return self._responder(200, lector.eventos(_entero(consulta.get("n", [None])[0], 30, 1, 200)))
                if ruta == "/api/alertas":
                    return self._responder(200, lector.alertas())
                raise ErrorApi(404, "Ruta desconocida")
            except ErrorApi as e:
                self._responder(e.codigo, {"error": e.mensaje})

        def do_POST(self):
            self._responder(405, {"error": "Método no permitido"})

    return Manejador


def main():
    parser = argparse.ArgumentParser(description="API_Central")
    parser.add_argument("--puerto", type=int, default=PUERTO_POR_DEFECTO)
    parser.add_argument("--db", default="wm.db")
    args = parser.parse_args()

    clave = os.environ.get("WM_API_KEY", "").strip()
    servidor = ThreadingHTTPServer(("0.0.0.0", args.puerto),
                                   crear_manejador(Avisos(args.db), Lector(args.db), clave))
    log(f"Escuchando en http://0.0.0.0:{args.puerto} | BD {args.db}")
    if not clave:
        log("AVISO: sin la variable WM_API_KEY, cualquiera que llegue a este puerto puede crear o cancelar alertas")
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        log("Apagando")


if __name__ == "__main__":
    main()
