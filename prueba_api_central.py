"""
Prueba de API_Central: lectura del estado desde la BD, alertas de clima con clave, límites y auditoría.
Usa la Central de verdad (con el Kafka simulado de stubs/) y la API de verdad por HTTP.

Uso: python prueba_api_central.py
"""

import http.client
import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
from http.server import ThreadingHTTPServer
from pathlib import Path

AQUI = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(AQUI, "stubs"), AQUI]

import API_Central     # noqa: E402
import WM_Central      # noqa: E402

CLAVE = "clave-de-prueba-123"
ok = True


def check(nombre, cond):
    global ok
    print(("  OK    " if cond else "  FALLA ") + nombre)
    ok &= bool(cond)


def esperar(cond, t=8):
    fin = time.time() + t
    while time.time() < fin:
        try:
            if cond():
                return True
        except Exception:
            pass
        time.sleep(0.15)
    return False


def http_(metodo, ruta, cuerpo=None, clave=None, puerto=18090, crudo=None, cabeceras=None):
    c = http.client.HTTPConnection("127.0.0.1", puerto, timeout=5)
    h = dict(cabeceras or {})
    if clave:
        h["X-API-Key"] = clave
    datos = crudo if crudo is not None else (json.dumps(cuerpo).encode() if cuerpo is not None else None)
    if datos is not None:
        h["Content-Type"] = "application/json"
    c.request(metodo, ruta, body=datos, headers=h)
    r = c.getresponse()
    texto = r.read().decode()
    cab = dict(r.getheaders())
    c.close()
    try:
        return r.status, json.loads(texto) if texto else None, cab
    except ValueError:
        return r.status, texto, cab


def auditoria(central, **f):
    cond = " AND ".join(f"{k}=?" for k in f) or "1"
    with central.db.lock:
        return [dict(x) for x in central.db.conn.execute(f"SELECT * FROM auditoria WHERE {cond}", tuple(f.values()))]


tmp = tempfile.mkdtemp()
ruta_db = os.path.join(tmp, "wm.db")

print("0) La API sin BD todavía")
sin_bd = ThreadingHTTPServer(("127.0.0.1", 18091), API_Central.crear_manejador(
    None, API_Central.Lector(os.path.join(tmp, "no_existe.db")), ""))
threading.Thread(target=sin_bd.serve_forever, daemon=True).start()
estado, cuerpo, _ = http_("GET", "/api/estado", puerto=18091)
check("sin BD responde 503 con un mensaje claro", estado == 503 and "base de datos" in cuerpo["error"])
sin_bd.shutdown()

print("1) Montaje: Central + API compartiendo wm.db")
central = WM_Central.Central(15300, "x", ruta_db)
threading.Thread(target=central.run, daemon=True).start()
ws = WM_Central.Estacion("WS-01", "Parque Central")
ws2 = WM_Central.Estacion("WS-02", "Jardin Norte")
for e in (ws, ws2):
    e.conectada = True
    central.ws[e.id] = e
    central.db.guardar_estacion(e)
avisos = API_Central.Avisos(ruta_db)
api = ThreadingHTTPServer(("127.0.0.1", 18090), API_Central.crear_manejador(avisos, API_Central.Lector(ruta_db), CLAVE))
threading.Thread(target=api.serve_forever, daemon=True).start()
time.sleep(1)

print("2) Lectura (abierta)")
estado, d, cab = http_("GET", "/api/estado")
check("GET /api/estado responde 200", estado == 200)
check("tiene estaciones, operarios, eventos, alertas y hora", all(k in d for k in ("estaciones", "operarios", "eventos", "alertas", "hora")))
check("las dos estaciones aparecen DISPONIBLE", {e["id"]: e["estado"] for e in d["estaciones"]} == {"WS-01": "DISPONIBLE", "WS-02": "DISPONIBLE"})
check("operarios iniciales FO-01..FO-05, todos libres", [o["id"] for o in d["operarios"]] == [f"FO-0{i}" for i in range(1, 6)]
      and all(o["riego"] is None for o in d["operarios"]))
check("CORS abierto para el Front", cab.get("Access-Control-Allow-Origin") == "*")
estado, d, _ = http_("GET", "/api/ws/WS-01")
check("GET /api/ws/WS-01", estado == 200 and d["ubicacion"] == "Parque Central" and d["alerta_clima"] is None)
check("GET de una WS que no existe -> 404", http_("GET", "/api/ws/WS-99")[0] == 404)
check("GET /api/ws lista las dos", len(http_("GET", "/api/ws")[1]) == 2)
check("GET /api/riegos y /api/eventos y /api/alertas responden", all(http_("GET", r)[0] == 200 for r in ("/api/riegos?n=5", "/api/eventos?n=5", "/api/alertas")))
check("n fuera de rango no rompe nada", http_("GET", "/api/eventos?n=abc")[0] == 200 and http_("GET", "/api/eventos?n=999999")[0] == 200)
check("ruta desconocida -> 404", http_("GET", "/api/otra")[0] == 404)
check("OPTIONS (CORS previo) -> 204", http_("OPTIONS", "/api/estado")[0] == 204)
check("la API no devuelve credenciales ni secretos", not any(x in json.dumps(http_("GET", "/api/estado")[1]).lower() for x in ("credencial", "secreto", "clave_maestra")))

print("3) Alertas de clima: la clave")
cuerpo_alerta = {"motivo": "HELADA", "ciudad": "Alicante", "temp": -4.8}
check("sin clave -> 401", http_("PUT", "/api/alertas/WS-01", cuerpo_alerta)[0] == 401)
check("clave incorrecta -> 401", http_("PUT", "/api/alertas/WS-01", cuerpo_alerta, clave="otra")[0] == 401)
check("DELETE sin clave -> 401", http_("DELETE", "/api/alertas/WS-01")[0] == 401)
check("...y la WS sigue DISPONIBLE", http_("GET", "/api/ws/WS-01")[1]["estado"] == "DISPONIBLE")
check("auditoría: intentos no autorizados anotados con IP",
      len([a for a in auditoria(central, accion="ACCESO_NO_AUTORIZADO") if a["ip"] == "127.0.0.1"]) == 3)

print("4) Alertas de clima: con clave")
estado, d, _ = http_("PUT", "/api/alertas/WS-01", cuerpo_alerta, clave=CLAVE)
check("con la clave -> 202", estado == 202 and d["motivo"] == "HELADA")
check("la Central la aplica: WS-01 FUERA_SERVICIO", esperar(lambda: central.ws["WS-01"].estado == "FUERA_SERVICIO"))
estado, d, _ = http_("GET", "/api/ws/WS-01")
check("la API lo ve (lee de la BD)", esperar(lambda: http_("GET", "/api/ws/WS-01")[1]["estado"] == "FUERA_SERVICIO")
      and http_("GET", "/api/ws/WS-01")[1]["alerta_clima"] == "HELADA")
check("WS-02 no se ve afectada", http_("GET", "/api/ws/WS-02")[1]["estado"] == "DISPONIBLE")
d = http_("GET", "/api/alertas")[1]
check("/api/alertas muestra la activa con la ciudad y la temperatura",
      d["activas"] and d["activas"][0]["ws"] == "WS-01" and "Alicante" in d["activas"][0]["detalle"] and "-4.8" in d["activas"][0]["detalle"])
check("...y el mensaje de WM_W", any("HELADA" in m["texto"] and "WS-01" in m["texto"] for m in d["mensajes"]))
check("auditoría: la Central anota la alerta con la IP de quien la envió",
      any(a["ip"] == "127.0.0.1" and "WS-01" in a["detalle"] for a in auditoria(central, accion="ALERTA_CLIMA")))
check("DELETE con clave -> 202", http_("DELETE", "/api/alertas/WS-01", clave=CLAVE)[0] == 202)
check("cancelar: WS-01 vuelve a DISPONIBLE", esperar(lambda: central.ws["WS-01"].estado == "DISPONIBLE")
      and esperar(lambda: http_("GET", "/api/ws/WS-01")[1]["estado"] == "DISPONIBLE"))
check("auditoría: fin de alerta anotado", len(auditoria(central, accion="ALERTA_CLIMA_FIN")) >= 1)
http_("PUT", "/api/alertas/WS-77", {"motivo": "LLUVIA", "ciudad": "X", "temp": 1}, clave=CLAVE)
check("alerta para una WS que no existe: la Central la rechaza y lo audita",
      esperar(lambda: any(a["resultado"] == "FALLO" for a in auditoria(central, accion="ALERTA_CLIMA"))))

print("5) Datos mal formados y límites")
check("ID con caracteres raros -> 400", http_("PUT", "/api/alertas/WS%2001", cuerpo_alerta, clave=CLAVE)[0] == 400)
check("motivo desconocido -> 400", http_("PUT", "/api/alertas/WS-01", {"motivo": "NIEVE"}, clave=CLAVE)[0] == 400)
check("cuerpo que no es JSON -> 400", http_("PUT", "/api/alertas/WS-01", crudo=b"esto no es json", clave=CLAVE)[0] == 400)
check("cuerpo JSON que no es un objeto -> 400", http_("PUT", "/api/alertas/WS-01", crudo=b"[1,2]", clave=CLAVE)[0] == 400)
check("cuerpo enorme -> 413 (sin leerlo entero)", http_("PUT", "/api/alertas/WS-01", crudo=b"x" * 70000, clave=CLAVE)[0] == 413)
check("Content-Length negativo -> 400", http_("PUT", "/api/alertas/WS-01", clave=CLAVE, cabeceras={"Content-Length": "-5"})[0] == 400)
check("ruta de escritura desconocida -> 404", http_("PUT", "/api/ws/WS-01", cuerpo_alerta, clave=CLAVE)[0] == 404)
check("POST -> 405", http_("POST", "/api/alertas/WS-01", cuerpo_alerta, clave=CLAVE)[0] == 405)
check("inyección SQL en el ID no pasa", http_("PUT", "/api/alertas/x';DROP%20TABLE%20estaciones;--", cuerpo_alerta, clave=CLAVE)[0] == 400)
check("la tabla estaciones sigue ahí", http_("GET", "/api/ws")[0] == 200 and len(http_("GET", "/api/ws")[1]) == 2)

print("5b) Clima medido (lo que muestra el Front)")
cuerpo_clima = {"ciudad": "Alicante", "temp": 14.5, "clima": "Clouds"}
check("PUT /api/clima sin clave -> 401", http_("PUT", "/api/clima/WS-01", cuerpo_clima)[0] == 401)
check("PUT /api/clima con clave -> 202", http_("PUT", "/api/clima/WS-01", cuerpo_clima, clave=CLAVE)[0] == 202)
cl = http_("GET", "/api/estado")[1].get("clima", {}).get("WS-01", {})
check("/api/estado devuelve el clima de WS-01", cl.get("temp") == 14.5 and cl.get("ciudad") == "Alicante" and cl.get("clima") == "Clouds")
check("/api/clima tambien lo devuelve", "WS-01" in http_("GET", "/api/clima")[1])
check("temp que no es un numero -> 400", http_("PUT", "/api/clima/WS-01", {"temp": "caliente"}, clave=CLAVE)[0] == 400)
check("temp imposible -> 400", http_("PUT", "/api/clima/WS-01", {"temp": 999}, clave=CLAVE)[0] == 400)
check("ID raro en /api/clima -> 400", http_("PUT", "/api/clima/WS%2001", cuerpo_clima, clave=CLAVE)[0] == 400)
API_Central.CADUCIDAD_CLIMA = -1
check("un clima que no se renueva caduca", "WS-01" not in http_("GET", "/api/estado")[1].get("clima", {}))
API_Central.CADUCIDAD_CLIMA = 120

print("6) La API solo lee")
con = sqlite3.connect(Path(ruta_db).resolve().as_uri() + "?mode=ro", uri=True)
try:
    con.execute("DELETE FROM estaciones")
    escribio = True
except sqlite3.OperationalError:
    escribio = False
check("la conexión de lectura no puede modificar la BD", not escribio)
con.close()
check("la API sigue funcionando tras todo", http_("GET", "/api/estado")[0] == 200)

print()
print("TODO OK" if ok else "HAY FALLOS")
sys.stdout.flush()
os._exit(0 if ok else 1)
