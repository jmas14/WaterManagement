"""
WM_Registry - Servicio de registro de las Watering Stations (API REST por HTTPS).

Uso: python WM_Registry.py [--puerto 8443] [--db wm.db] [--certs certs] [--hosts IP_O_NOMBRE ...]

Para trabajar, una WS tiene que darse de alta aquí antes de autenticarse en la Central:
indica su ID y su ubicación y el Registry le devuelve una CREDENCIAL (un secreto aleatorio
de 256 bits). La WS la guarda y con ella se autentica después en la Central. Sin alta, la
Central la deniega.

API (todo en JSON, solo por HTTPS):
  POST   /api/ws        {"id": "WS-01", "ubicacion": "Parque Central"}   alta
                        -> 201 {"id","ubicacion","credencial"}  (la credencial solo se muestra ahora)
                        -> 409 si ese ID ya existe
  GET    /api/ws        lista de WS registradas (sin credenciales)
  GET    /api/ws/{id}   datos de una WS (sin credencial)
  PUT    /api/ws/{id}   {"ubicacion": "..."}   cambia la ubicación      (pide la credencial)
  DELETE /api/ws/{id}   baja                                            (pide la credencial)
Las operaciones PUT y DELETE llevan la cabecera  Authorization: Bearer <credencial>  para que
nadie pueda dar de baja a una WS ajena.

La credencial se guarda CIFRADA (AES-256-GCM con una clave maestra, ver seguridad.py): ni
en el disco ni en la base de datos aparece en claro. La base de datos es la misma wm.db de la
Central (tabla registro_ws), de modo que la Central puede comprobar a las WS sin llamar al Registry.

Certificado: autofirmado. Si no existe, se crea en --certs la primera vez que arranca. El
Monitor lo lleva copiado (registry.crt) y solo confía en ESE certificado (certificate pinning).
"""

import argparse
import hmac
import json
import re
import secrets
import socket
import sqlite3
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

import seguridad

PUERTO_POR_DEFECTO = 8443
MAX_CUERPO = 4096
ID_VALIDO = re.compile(r"^[A-Za-z0-9_-]{1,20}$")
MAX_UBICACION = 60


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] [REGISTRY] {msg}", flush=True)


def _ahora():
    return time.strftime("%Y-%m-%d %H:%M:%S")


# =========================================================
# BASE DE DATOS
# =========================================================

class Registro:
    def __init__(self, ruta_db):
        self.conn = sqlite3.connect(ruta_db, check_same_thread=False, timeout=10)
        self.conn.row_factory = sqlite3.Row
        self.lock = threading.Lock()
        with self.lock:
            # WAL: el Registry y la Central pueden usar el mismo fichero a la vez
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA busy_timeout=10000")
        with self.lock, self.conn:
            self.conn.execute("""
                CREATE TABLE IF NOT EXISTS registro_ws (
                    id TEXT PRIMARY KEY,
                    ubicacion TEXT NOT NULL,
                    secreto_cif TEXT NOT NULL,
                    alta TEXT NOT NULL,
                    modificada TEXT
                )""")
        self.clave_maestra = seguridad.cargar_clave_maestra(ruta_db)
        self.auditoria = seguridad.Auditoria(self.conn, self.lock, ruta_db + ".auditoria.jsonl")

    def alta(self, id_ws, ubicacion):
        """Devuelve la credencial en claro (solo esta vez) o None si el ID ya existe."""
        credencial = secrets.token_urlsafe(32)
        try:
            with self.lock, self.conn:
                self.conn.execute("INSERT INTO registro_ws (id, ubicacion, secreto_cif, alta) VALUES (?,?,?,?)",
                                  (id_ws, ubicacion,
                                   seguridad.cifrar_secreto(self.clave_maestra, credencial, id_ws), _ahora()))
        except sqlite3.IntegrityError:
            return None
        return credencial

    def obtener(self, id_ws):
        with self.lock:
            fila = self.conn.execute("SELECT id, ubicacion, alta, modificada FROM registro_ws WHERE id=?",
                                     (id_ws,)).fetchone()
        return dict(fila) if fila else None

    def listar(self):
        with self.lock:
            return [dict(f) for f in self.conn.execute(
                "SELECT id, ubicacion, alta, modificada FROM registro_ws ORDER BY id")]

    def credencial_valida(self, id_ws, credencial):
        with self.lock:
            fila = self.conn.execute("SELECT secreto_cif FROM registro_ws WHERE id=?", (id_ws,)).fetchone()
        if fila is None:
            return False
        try:
            real = seguridad.descifrar_secreto(self.clave_maestra, fila["secreto_cif"], id_ws)
        except Exception:
            return False
        return hmac.compare_digest(real.encode("utf-8"), credencial.encode("utf-8"))

    def modificar(self, id_ws, ubicacion):
        with self.lock, self.conn:
            self.conn.execute("UPDATE registro_ws SET ubicacion=?, modificada=? WHERE id=?",
                              (ubicacion, _ahora(), id_ws))

    def baja(self, id_ws):
        with self.lock, self.conn:
            self.conn.execute("DELETE FROM registro_ws WHERE id=?", (id_ws,))


# =========================================================
# API REST
# =========================================================

class ErrorApi(Exception):
    def __init__(self, codigo, mensaje):
        super().__init__(mensaje)
        self.codigo, self.mensaje = codigo, mensaje


def _crear_manejador(registro):
    aud = registro.auditoria

    class Manejador(BaseHTTPRequestHandler):
        server_version = "WM_Registry"
        sys_version = ""

        def _responder(self, codigo, objeto=None):
            datos = b"" if objeto is None else json.dumps(objeto, ensure_ascii=False).encode("utf-8")
            self.send_response(codigo)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(datos)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            if datos:
                self.wfile.write(datos)

        def _ip(self):
            return self.client_address[0]

        def _leer_crudo(self):
            """Lee SIEMPRE el cuerpo de la petición, aunque luego se rechace: si se cierra la
            conexión con datos sin leer, el cliente recibe un 'connection reset' en vez del error."""
            largo = int(self.headers.get("Content-Length") or 0)
            self._crudo = self.rfile.read(min(largo, MAX_CUERPO + 1)) if largo else b""
            self._largo = largo
            if largo > MAX_CUERPO:
                self.close_connection = True

        def _cuerpo(self):
            if self._largo > MAX_CUERPO:
                raise ErrorApi(413, "Petición demasiado grande")
            if not self.headers.get("Content-Type", "").startswith("application/json"):
                raise ErrorApi(415, "Se espera application/json")
            try:
                cuerpo = json.loads(self._crudo or b"{}")
            except ValueError:
                raise ErrorApi(400, "JSON no válido")
            if not isinstance(cuerpo, dict):
                raise ErrorApi(400, "Se espera un objeto JSON")
            return cuerpo

        def _exigir_credencial(self, id_ws):
            """401 si la cabecera Authorization: Bearer <credencial> no corresponde a esa WS."""
            cab = self.headers.get("Authorization", "")
            credencial = cab[7:].strip() if cab.lower().startswith("bearer ") else ""
            if not credencial or not registro.credencial_valida(id_ws, credencial):
                aud.registrar(id_ws, "REGISTRY_AUTH", "FALLO", f"{self.command} con credencial incorrecta", self._ip())
                log(f"{self.command} sobre {id_ws} rechazada desde {self._ip()}: credencial incorrecta")
                raise ErrorApi(401, "Falta la credencial o no es correcta")

        def _atender(self, metodo):
            ruta = urlparse(self.path).path
            try:
                self._leer_crudo()
                m = re.fullmatch(r"/api/ws(?:/([A-Za-z0-9_-]{1,20}))?", ruta)
                if not m:
                    raise ErrorApi(404, "No encontrado")
                id_ruta = m.group(1)

                if metodo == "POST" and id_ruta is None:
                    cuerpo = self._cuerpo()
                    id_ws, ubicacion = cuerpo.get("id"), cuerpo.get("ubicacion")
                    if not isinstance(id_ws, str) or not ID_VALIDO.match(id_ws):
                        raise ErrorApi(400, "'id' debe tener 1 a 20 caracteres: letras, números, - o _")
                    if not isinstance(ubicacion, str) or not ubicacion.strip() or len(ubicacion) > MAX_UBICACION:
                        raise ErrorApi(400, f"'ubicacion' debe ser un texto de 1 a {MAX_UBICACION} caracteres")
                    ubicacion = ubicacion.strip()
                    credencial = registro.alta(id_ws, ubicacion)
                    if credencial is None:
                        aud.registrar(id_ws, "REGISTRY_ALTA", "FALLO", "el ID ya estaba registrado", self._ip())
                        raise ErrorApi(409, f"{id_ws} ya está registrada")
                    aud.registrar(id_ws, "REGISTRY_ALTA", "OK", f"ubicación '{ubicacion}'", self._ip())
                    log(f"Alta de {id_ws} ('{ubicacion}') desde {self._ip()}")
                    return self._responder(201, {"id": id_ws, "ubicacion": ubicacion, "credencial": credencial})

                if metodo == "GET" and id_ruta is None:
                    return self._responder(200, registro.listar())

                if id_ruta is None:
                    raise ErrorApi(405, "Método no permitido")
                if metodo == "GET":
                    ws = registro.obtener(id_ruta)
                    if ws is None:
                        raise ErrorApi(404, f"{id_ruta} no está registrada")
                    return self._responder(200, ws)

                if metodo in ("PUT", "DELETE"):
                    if registro.obtener(id_ruta) is None:
                        raise ErrorApi(404, f"{id_ruta} no está registrada")
                    self._exigir_credencial(id_ruta)
                    if metodo == "PUT":
                        ubicacion = self._cuerpo().get("ubicacion")
                        if not isinstance(ubicacion, str) or not ubicacion.strip() or len(ubicacion) > MAX_UBICACION:
                            raise ErrorApi(400, f"'ubicacion' debe ser un texto de 1 a {MAX_UBICACION} caracteres")
                        registro.modificar(id_ruta, ubicacion.strip())
                        aud.registrar(id_ruta, "REGISTRY_MODIFICACION", "OK", f"ubicación '{ubicacion.strip()}'", self._ip())
                        log(f"{id_ruta} cambia su ubicación a '{ubicacion.strip()}'")
                        return self._responder(200, registro.obtener(id_ruta))
                    registro.baja(id_ruta)
                    aud.registrar(id_ruta, "REGISTRY_BAJA", "OK", "baja solicitada por la propia WS", self._ip())
                    log(f"Baja de {id_ruta} desde {self._ip()}")
                    return self._responder(204)

                raise ErrorApi(405, "Método no permitido")
            except ErrorApi as e:
                self._responder(e.codigo, {"error": e.mensaje})
            except (ssl.SSLError, ConnectionError, socket.timeout):
                raise
            except Exception as e:           # una petición que falla no debe tumbar el servicio
                log(f"Error en {metodo} {ruta}: {e!r}")
                aud.registrar("REGISTRY", "ERROR", "FALLO", f"{metodo} {ruta}: {e!r}", self._ip())
                self._responder(500, {"error": "Error interno"})

        def do_GET(self): self._atender("GET")
        def do_POST(self): self._atender("POST")
        def do_PUT(self): self._atender("PUT")
        def do_DELETE(self): self._atender("DELETE")

        def log_message(self, *args):
            pass

    return Manejador


class ServidorHttps(ThreadingHTTPServer):
    daemon_threads = True

    def get_request(self):
        """Hace el apretón de manos TLS en el hilo de la conexión, no en el que acepta: un cliente
        lento o que no habla TLS no puede bloquear a los demás."""
        sock, addr = super().get_request()
        sock.settimeout(10)
        return sock, addr

    def finish_request(self, request, client_address):
        try:
            conexion = self.contexto.wrap_socket(request, server_side=True)
        except (ssl.SSLError, OSError) as e:
            log(f"Conexión de {client_address[0]} rechazada: no es TLS válido ({getattr(e, 'reason', e)})")
            return
        super().finish_request(conexion, client_address)


def crear_servidor(ruta_db, puerto, carpeta_certs, hosts):
    registro = Registro(ruta_db)
    crt, key = seguridad.generar_certificado(carpeta_certs, hosts)
    contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    contexto.minimum_version = ssl.TLSVersion.TLSv1_2
    contexto.load_cert_chain(crt, key)
    servidor = ServidorHttps(("0.0.0.0", puerto), _crear_manejador(registro))
    servidor.contexto = contexto
    servidor.registro = registro
    return servidor


def main():
    parser = argparse.ArgumentParser(description="WM_Registry")
    parser.add_argument("--puerto", type=int, default=PUERTO_POR_DEFECTO)
    parser.add_argument("--db", default="wm.db", help="SQLite compartida con la Central")
    parser.add_argument("--certs", default="certs", help="carpeta del certificado y la clave")
    parser.add_argument("--hosts", nargs="*", default=["localhost", "127.0.0.1", "registry"],
                        help="nombres o IPs por los que se accede (van en el certificado)")
    args = parser.parse_args()
    servidor = crear_servidor(args.db, args.puerto, args.certs, args.hosts)
    log(f"Registry en https://0.0.0.0:{args.puerto} | BD {args.db} | certificado en {args.certs}")
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        log("Apagando Registry")


if __name__ == "__main__":
    main()
