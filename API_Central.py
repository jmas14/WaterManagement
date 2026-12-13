"""
API_Central - API REST de la Central (Release 2). Versión básica: solo alertas de clima.

Uso: python API_Central.py [--puerto 8090] [--db wm.db]

WM_W la llama para avisar de que una WS tiene mal clima o de que vuelve a tenerlo bueno.
API_Central NO habla directamente con la Central: deja cada aviso como una fila nueva en
la tabla avisos_clima de la BD compartida (wm.db), igual que el Registry deja ahí las
credenciales. La Central revisa esa tabla cada segundo (bucle_avisos_clima) y aplica
los avisos en orden.

Rutas (JSON):
  PUT    /api/alertas/<id_ws>   {"motivo": "HELADA"|"LLUVIA", "ciudad": "...", "temp": -4.8}
                                -> 202: alerta registrada (la Central la aplicará)
  DELETE /api/alertas/<id_ws>   -> 202: cancelación registrada
Errores: 400 (datos mal formados), 404 (ruta desconocida).
"""

import argparse
import json
import re
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PUERTO_POR_DEFECTO = 8090
ID_VALIDO = re.compile(r"^[A-Za-z0-9_-]{1,20}$")   # mismo formato de ID que usa la Central
MOTIVOS = {"HELADA", "LLUVIA"}                       # los que decide motivo_alerta() en WM_W


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] [API_CENTRAL] {msg}", flush=True)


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

    def guardar(self, id_ws, tipo, motivo=None, detalle=None, ip=None):
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT INTO avisos_clima (ts, id_ws, tipo, motivo, detalle, ip) VALUES (?, ?, ?, ?, ?, ?)",
                (time.strftime("%Y-%m-%d %H:%M:%S"), id_ws, tipo, motivo, detalle, ip))


def crear_manejador(avisos):
    class Manejador(BaseHTTPRequestHandler):
        server_version = "API_Central"

        def log_message(self, formato, *args):
            pass                          # sin el log por defecto de http.server

        def _responder(self, codigo, datos):
            cuerpo = json.dumps(datos, ensure_ascii=False).encode("utf-8")
            self.send_response(codigo)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(cuerpo)))
            self.end_headers()
            self.wfile.write(cuerpo)

        def _id_ws(self):
            """Devuelve el <id_ws> de /api/alertas/<id_ws>, o None si la ruta no es esa."""
            partes = self.path.split("?")[0].strip("/").split("/")
            if len(partes) == 3 and partes[0] == "api" and partes[1] == "alertas":
                return partes[2]
            return None

        def do_PUT(self):
            """WM_W avisa de una alerta de clima en una WS."""
            id_ws = self._id_ws()
            if id_ws is None:
                return self._responder(404, {"error": "Ruta desconocida"})
            if not ID_VALIDO.match(id_ws):
                return self._responder(400, {"error": "ID de WS no válido"})
            try:
                largo = int(self.headers.get("Content-Length", 0))
                datos = json.loads(self.rfile.read(largo) or b"{}")
            except (ValueError, json.JSONDecodeError):
                return self._responder(400, {"error": "El cuerpo debe ser JSON"})
            motivo = str(datos.get("motivo", "")).upper()
            if motivo not in MOTIVOS:
                return self._responder(400, {"error": f"motivo debe ser uno de {sorted(MOTIVOS)}"})
            detalle = f"{datos.get('ciudad', '?')}, {datos.get('temp', '?')} C"
            ip = self.client_address[0]
            avisos.guardar(id_ws, "ALERTA", motivo, detalle, ip)
            log(f"Alerta {motivo} en {id_ws} ({detalle}) desde {ip}")
            self._responder(202, {"id_ws": id_ws, "aviso": "ALERTA", "motivo": motivo})

        def do_DELETE(self):
            """WM_W avisa de que el clima de una WS vuelve a ser favorable."""
            id_ws = self._id_ws()
            if id_ws is None:
                return self._responder(404, {"error": "Ruta desconocida"})
            if not ID_VALIDO.match(id_ws):
                return self._responder(400, {"error": "ID de WS no válido"})
            ip = self.client_address[0]
            avisos.guardar(id_ws, "CANCELACION", ip=ip)
            log(f"Fin de la alerta en {id_ws} desde {ip}")
            self._responder(202, {"id_ws": id_ws, "aviso": "CANCELACION"})

        def do_GET(self):
            self._responder(404, {"error": "Ruta desconocida"})

        do_POST = do_GET

    return Manejador


def main():
    parser = argparse.ArgumentParser(description="API_Central (alertas de clima)")
    parser.add_argument("--puerto", type=int, default=PUERTO_POR_DEFECTO)
    parser.add_argument("--db", default="wm.db")
    args = parser.parse_args()

    servidor = ThreadingHTTPServer(("0.0.0.0", args.puerto), crear_manejador(Avisos(args.db)))
    log(f"Escuchando en http://0.0.0.0:{args.puerto} | BD {args.db}")
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        log("Apagando")


if __name__ == "__main__":
    main()