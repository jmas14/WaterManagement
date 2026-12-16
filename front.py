"""
Front - página web pública del panel de la Central de WaterManagement.

Solo sirve ficheros estáticos (front/index.html). La página, en el navegador, hace
peticiones GET a la API_Central (API_Central.py) cada segundo y pinta el cuadro de
monitorización: estado de cada WS, operarios, clima y alertas de WM_W y mensajes.

Uso: python front.py                  (puerto 8091, o la variable FRONT_PORT)
Variable API_URL: dirección pública de la API_Central, p. ej. http://54.205.133.6:8090.
Si no se define, la página usa la misma máquina por la que se accede, puerto 8090.
"""

import json
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CARPETA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "front")


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] [FRONT] {msg}", flush=True)


class Manejador(BaseHTTPRequestHandler):
    def _enviar(self, codigo, tipo, datos):
        self.send_response(codigo)
        self.send_header("Content-Type", tipo)
        self.send_header("Content-Length", str(len(datos)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(datos)

    def do_GET(self):
        ruta = self.path.split("?")[0]
        if ruta == "/config.js":
            api = os.environ.get("API_URL", "").strip()
            return self._enviar(200, "application/javascript; charset=utf-8",
                                f"window.WM_API_URL = {json.dumps(api)};".encode("utf-8"))
        if ruta in ("/", "/index.html"):
            try:
                with open(os.path.join(CARPETA, "index.html"), "rb") as f:
                    return self._enviar(200, "text/html; charset=utf-8", f.read())
            except OSError:
                return self._enviar(500, "text/plain; charset=utf-8", b"Falta front/index.html")
        self._enviar(404, "text/plain; charset=utf-8", "No encontrado".encode("utf-8"))

    def log_message(self, *args):
        pass


def main():
    puerto = int(os.environ.get("FRONT_PORT", "8091"))
    servidor = ThreadingHTTPServer(("0.0.0.0", puerto), Manejador)
    log(f"Front en http://0.0.0.0:{puerto} (API: {os.environ.get('API_URL') or 'misma máquina, puerto 8090'})")
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        log("Apagando Front")


if __name__ == "__main__":
    main()
