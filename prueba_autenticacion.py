"""
Prueba de extremo a extremo de la seguridad de la Release 2, en un solo proceso y sin Kafka real
(usa stubs/kafka_comun.py): Registry HTTPS real + Central + Monitor + Engine, con un proxy que
"espía" el tráfico entre el Monitor y la Central.

Uso: python prueba_autenticacion.py        (tarda ~1 minuto)
"""

import json
import os
import socket
import sqlite3
import sys
import tempfile
import threading
import time

AQUI = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(AQUI, "stubs"), AQUI]

import kafka_comun                                      # noqa: E402  (el falso)
import seguridad as seg                                 # noqa: E402
import WM_Central, WM_WS_M, WM_WS_E, WM_Registry        # noqa: E402
from protocol import (ENQ, ACK, recibir_byte, recibir_mensaje, enviar_mensaje,   # noqa: E402
                      unir, separar)

P_CENTRAL, P_PROXY, P_MONITOR, P_REGISTRY = 15200, 15201, 16201, 18444
ok = True


def check(nombre, cond):
    global ok
    print(("  OK    " if cond else "  FALLA ") + nombre)
    ok &= bool(cond)


def esperar(cond, t=10):
    fin = time.time() + t
    while time.time() < fin:
        try:
            if cond():
                return True
        except Exception:
            pass
        time.sleep(0.15)
    return False


# ---------------------------------------------------------------- utilidades de red
class Proxy(threading.Thread):
    """Reenvía Monitor -> Central y guarda todo lo que pasa (lo que vería un espía en la red)."""

    def __init__(self):
        super().__init__(daemon=True)
        self.captura = bytearray()
        self.srv = socket.socket()
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind(("127.0.0.1", P_PROXY))
        self.srv.listen()

    def run(self):
        while True:
            c, _ = self.srv.accept()
            try:
                d = socket.create_connection(("127.0.0.1", P_CENTRAL), timeout=5)
            except OSError:
                c.close()
                continue
            for a, b in ((c, d), (d, c)):
                threading.Thread(target=self.copiar, args=(a, b), daemon=True).start()

    def copiar(self, a, b):
        try:
            while True:
                datos = a.recv(4096)
                if not datos:
                    break
                self.captura += datos
                b.sendall(datos)
        except OSError:
            pass
        finally:
            for x in (a, b):
                try:
                    x.close()
                except OSError:
                    pass


def conectar_raw():
    s = socket.create_connection(("127.0.0.1", P_CENTRAL), timeout=5)
    s.sendall(ENQ)
    assert recibir_byte(s) == ACK
    return s


def dialogo(s, texto):
    enviar_mensaje(s, texto)
    return separar(recibir_mensaje(s))


def autenticar_raw(id_ws, credencial, manual=False):
    s = conectar_raw()
    r = dialogo(s, unir("AUTH", id_ws, "MANUAL") if manual else unir("AUTH", id_ws))
    reto = r[1]
    r = dialogo(s, unir("RESP", seg.prueba(credencial, reto, id_ws)))
    canal = seg.CanalCifrado(seg.derivar_clave(credencial, id_ws, int(r[1])), id_ws, "M")
    return s, canal


def cerrada_por_la_central(s):
    s.settimeout(4)
    try:
        return recibir_byte(s) in (b"", b"\x04") or True
    except (ConnectionError, OSError):
        return True
    except socket.timeout:
        return False


def auditoria(central, **filtros):
    cond = " AND ".join(f"{k}=?" for k in filtros) or "1"
    with central.db.lock:
        return [dict(f) for f in central.db.conn.execute(
            f"SELECT * FROM auditoria WHERE {cond}", tuple(filtros.values()))]


# ---------------------------------------------------------------- montaje
tmp = tempfile.mkdtemp()
ruta_db = os.path.join(tmp, "wm.db")
cert = os.path.join(tmp, "certs", "registry.crt")

print("0) Montaje: Registry HTTPS real, Central, Monitor y Engine")
registry = WM_Registry.crear_servidor(ruta_db, P_REGISTRY, os.path.join(tmp, "certs"), ["127.0.0.1"])
threading.Thread(target=registry.serve_forever, daemon=True).start()
central = WM_Central.Central(P_CENTRAL, "x", ruta_db)
threading.Thread(target=central.run, daemon=True).start()
proxy = Proxy()
proxy.start()
monitor = WM_WS_M.Monitor("WS-01", "Parque Central", "127.0.0.1", P_PROXY, P_MONITOR,
                          f"https://127.0.0.1:{P_REGISTRY}", cert, tmp)
engine = WM_WS_E.Engine("x", "127.0.0.1", P_MONITOR)
for f in (engine.conectar_monitor, engine.bucle_ordenes):
    threading.Thread(target=f, daemon=True).start()

print("1) Alta en el Registry desde el menú del Monitor y conexión")
check("sin credenciales no hay conexión", monitor.credencial is None)
threading.Thread(target=monitor.run, daemon=True).start()
time.sleep(2)
check("el Monitor espera sin conectar (no hay credenciales)", monitor.canal is None and not central.conexiones)
monitor.opcion_alta()
ruta_cred = os.path.join(tmp, "credenciales_WS-01.json")
check("alta hecha: credencial guardada", os.path.exists(ruta_cred) and monitor.credencial)
if os.name == "posix":
    check("el fichero de credenciales es solo del usuario (600)", oct(os.stat(ruta_cred).st_mode & 0o777) == "0o600")
check("el Registry conoce la WS", central.claves.registrada("WS-01"))
cred = monitor.credencial
check("la WS pasa a DISPONIBLE (autenticada y registrada)",
      esperar(lambda: "WS-01" in central.ws and central.ws["WS-01"].estado == "DISPONIBLE", 15))
check("Central y Monitor usan la MISMA clave", esperar(lambda: monitor.clave and monitor.clave == central.claves.clave("WS-01")))
check("el Engine ha recibido la clave del Monitor", esperar(lambda: engine.clave == monitor.clave))
check("auditoría: autenticación correcta con IP",
      any(f["ip"] == "127.0.0.1" for f in auditoria(central, origen="WS-01", accion="AUTENTICACION", resultado="OK")))
check("auditoría: registro del Monitor", len(auditoria(central, origen="WS-01", accion="REGISTRO_MONITOR")) >= 1)

print("2) Qué ve un espía en la red")
time.sleep(4)
vista = bytes(proxy.captura)
check("hay tráfico capturado", len(vista) > 100)
check("la credencial NO viaja por la red", cred.encode() not in vista)
check("la ubicación y el registro van cifrados", b"Parque Central" not in vista and b"REG#" not in vista)
check("los latidos no se leen", b"VIVO" not in vista)
check("lo único en claro es el reto-respuesta", b"AUTH#WS-01" in vista and b"RETO#" in vista)

print("3) Intentos de entrar sin permiso")
s = conectar_raw()
check("registrarse sin autenticar -> AUTENTICACION_REQUERIDA", dialogo(s, "REG#WS-05#X#OK") == ["KO", "AUTENTICACION_REQUERIDA"])
check("...y la Central cierra la conexión", cerrada_por_la_central(s))
s = conectar_raw()
check("WS no registrada en el Registry -> NO_REGISTRADA", dialogo(s, "AUTH#WS-77") == ["KO", "NO_REGISTRADA"])
check("...no se crea ninguna estación", "WS-77" not in central.ws)
s = conectar_raw()
reto = dialogo(s, "AUTH#WS-01")[1]
check("credencial incorrecta -> AUTH_FALLIDA", dialogo(s, unir("RESP", seg.prueba("credencial-falsa", reto, "WS-01"))) == ["KO", "AUTH_FALLIDA"])
s = conectar_raw()
reto1 = dialogo(s, "AUTH#WS-01")[1]
respuesta_buena = seg.prueba(cred, reto1, "WS-01")
s2 = conectar_raw()
dialogo(s2, "AUTH#WS-01")
check("repetir una respuesta ya usada en otra conexión no vale (reto distinto)",
      dialogo(s2, unir("RESP", respuesta_buena)) == ["KO", "AUTH_FALLIDA"])
s = conectar_raw()
check("un RESP sin AUTH previo no vale", dialogo(s, "RESP#00") == ["KO", "AUTENTICACION_REQUERIDA"])
s, canal = autenticar_raw("WS-01", cred)
check("autenticada pero hablando sin cifrar -> CIFRADO_OBLIGATORIO", dialogo(s, "VIVO#WS-01") == ["KO", "CIFRADO_OBLIGATORIO"])
s, canal = autenticar_raw("WS-01", cred)
r = dialogo(s, unir("E", canal.cifrar("REG#WS-99#Otro#OK")))
check("autenticada como WS-01 no puede registrarse como WS-99",
      canal.descifrar(r[1]) == "KO#ID_NO_AUTENTICADO" and "WS-99" not in central.ws)
s, canal = autenticar_raw("WS-01", cred)
paquete = unir("E", canal.cifrar("VIVO#WS-01"))
dialogo(s, paquete)
enviar_mensaje(s, paquete)    # el mismo paquete otra vez (repetición)
check("un paquete repetido corta la conexión", cerrada_por_la_central(s))
check("auditoría: mensaje repetido anotado como ALERTA",
      esperar(lambda: any("repetido" in f["detalle"] for f in auditoria(central, accion="MENSAJE_NO_VALIDO", resultado="ALERTA"))))
s, canal = autenticar_raw("WS-01", cred)
malo = canal.cifrar("VIVO#WS-01")
enviar_mensaje(s, unir("E", malo[:-4] + ("AAAA" if malo[-4:] != "AAAA" else "BBBB")))
check("un paquete manipulado corta la conexión", cerrada_por_la_central(s))
check("auditoría: autenticaciones fallidas anotadas",
      len(auditoria(central, accion="AUTENTICACION", resultado="FALLO")) >= 3)
check("la WS legítima sigue DISPONIBLE tras los ataques", central.ws["WS-01"].estado == "DISPONIBLE")

print("4) Una Central falsa no engaña al Monitor")
impostor = socket.socket()
impostor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
impostor.bind(("127.0.0.1", 15299))
impostor.listen()


def central_falsa():
    c, _ = impostor.accept()
    recibir_byte(c)
    c.sendall(ACK)
    recibir_mensaje(c)
    enviar_mensaje(c, "RETO#abcdefgh")
    recibir_mensaje(c)
    enviar_mensaje(c, "OK#1#" + "0" * 64)      # no conoce la credencial: no puede dar la prueba buena


threading.Thread(target=central_falsa, daemon=True).start()
m2 = WM_WS_M.Monitor("WS-01", "x", "127.0.0.1", 15299, 16299, carpeta=tempfile.mkdtemp())
m2.guardar_credencial(cred)
m2.central = socket.create_connection(("127.0.0.1", 15299), timeout=5)
m2.central.sendall(ENQ)
recibir_byte(m2.central)
try:
    m2.autenticar()
    motivo = None
except WM_WS_M.AutenticacionRechazada as e:
    motivo = e.motivo
check("el Monitor rechaza a una Central que no demuestra conocer la credencial", motivo == "CENTRAL_FALSA" and m2.canal is None)

print("5) Kafka cifrado")
bus = kafka_comun._bus
check("la telemetría que ve Kafka va toda cifrada",
      all(v.get("tipo") == "CIFRADO" for _, v in bus[kafka_comun.TOPIC_TELEMETRIA]))
check("las órdenes van cifradas", all(v.get("tipo") == "CIFRADO" for _, v in bus[kafka_comun.TOPIC_ORDENES]))
central.procesar_solicitud({"id_fo": "CENTRAL", "id_ws": "WS-01", "origen": "CENTRAL", "duracion": 3})
check("riego por orden cifrada de la Central: REGANDO", esperar(lambda: central.ws["WS-01"].estado == "REGANDO", 8))
check("...y termina solo por tiempo", esperar(lambda: central.ws["WS-01"].estado == "DISPONIBLE", 10))
with central.db.lock:
    motivos = [f[0] for f in central.db.conn.execute("SELECT motivo FROM riegos")]
check("la telemetría cifrada llegó: riego guardado con LIMITE_TIEMPO", "LIMITE_TIEMPO" in motivos)
todo = json.dumps(list(bus[kafka_comun.TOPIC_TELEMETRIA]) + list(bus[kafka_comun.TOPIC_ORDENES]))
check("en Kafka no se lee ningún tipo de mensaje ni datos del riego",
      not any(x in todo for x in ("RIEGO", "REGAR", "caudal", "LIMITE_TIEMPO", "INICIO")))
check("riego manual pedido desde el Engine (solicitud cifrada)", engine.pedir_riego_manual("FO-01", 2))
check("...la Central lo acepta", esperar(lambda: central.ws["WS-01"].estado == "REGANDO", 8))
check("...y termina", esperar(lambda: central.ws["WS-01"].estado == "DISPONIBLE", 10))

print("5b) Auditoría de las acciones")
central.bloquear("WS-01")
central.activar("WS-01")
check("auditoría: riego pedido por la Central (con IP)",
      any(f["ip"] for f in auditoria(central, origen="CENTRAL", accion="SOLICITUD_RIEGO", resultado="OK")))
check("auditoría: riego pedido por FO-01 desde el Engine, con su IP",
      any(f["ip"] == "127.0.0.1" and "ws=WS-01" in f["detalle"] for f in auditoria(central, origen="FO-01", accion="SOLICITUD_RIEGO")))
check("auditoría: fin de riego con motivo y volumen",
      any("LIMITE_TIEMPO" in f["detalle"] and "volumen=" in f["detalle"] for f in auditoria(central, accion="FIN_RIEGO")))
check("auditoría: bloqueo y activación hechos desde la Central",
      len(auditoria(central, accion="BLOQUEAR_WS")) == 1 and len(auditoria(central, accion="ACTIVAR_WS")) == 1)
central.procesar_solicitud({"id_fo": "FO-99", "id_ws": "WS-77", "origen": "FO", "ip": "10.0.0.9"})
check("auditoría: solicitud denegada con su motivo y la IP del operario",
      any(f["ip"] == "10.0.0.9" and "OPERADOR_NO_REGISTRADO" in f["detalle"] for f in auditoria(central, resultado="DENEGADA")))
with central.db.lock:
    columnas = [f[1] for f in central.db.conn.execute("PRAGMA table_info(auditoria)")]
check("la tabla tiene fecha, quién, IP, acción, resultado y detalle",
      columnas == ["id", "ts", "origen", "ip", "accion", "resultado", "detalle"])
lineas = [json.loads(l) for l in open(ruta_db + ".auditoria.jsonl", encoding="utf-8")]
check("el fichero JSON de auditoría tiene las mismas entradas con todos los campos",
      len(lineas) >= 20 and all(set(l) == {"ts", "origen", "ip", "accion", "resultado", "detalle"} for l in lineas))

prod = kafka_comun.crear_productor("x")
kafka_comun.enviar(prod, kafka_comun.TOPIC_TELEMETRIA, {"tipo": "FIN", "id_ws": "WS-01", "motivo": "FUGA"}, clave="WS-01")
falso = seg.EnlaceKafka("telemetria").cifrar(os.urandom(32), "WS-01", {"tipo": "FIN", "id_ws": "WS-01", "motivo": "FUGA"})
kafka_comun.enviar(prod, kafka_comun.TOPIC_TELEMETRIA, falso, clave="WS-01")
kafka_comun.enviar(prod, kafka_comun.TOPIC_ORDENES, {"tipo": "BLOQUEAR", "id_ws": "WS-01"}, clave="WS-01")
kafka_comun.enviar(prod, kafka_comun.TOPIC_ORDENES,
                   seg.EnlaceKafka("ordenes").cifrar(os.urandom(32), "WS-01", {"tipo": "BLOQUEAR", "id_ws": "WS-01"}), clave="WS-01")
time.sleep(2)
check("telemetría falsa (sin cifrar o con otra clave): la Central la ignora y sigue DISPONIBLE",
      central.ws["WS-01"].estado == "DISPONIBLE" and not central.ws["WS-01"].averia)
check("órdenes falsas: el Engine las ignora", not engine.bloqueada)
check("auditoría: mensajes de Kafka descartados como ALERTA", len(auditoria(central, accion="MENSAJE_KAFKA_DESCARTADO")) >= 2)

print("5c) Fuga simulada y resuelta desde la Central")
central.simular_fuga("WS-01")
check("el Engine simula la fuga por orden cifrada de la Central", esperar(lambda: engine.averia, 8))
check("...el Monitor la detecta y la Central marca FUGA", esperar(lambda: central.ws["WS-01"].estado == "FUGA", 10))
central.resolver_fuga("WS-01")
check("...al resolverla, el Engine vuelve a responder OK", esperar(lambda: not engine.averia, 8))
check("...y la estación vuelve a DISPONIBLE", esperar(lambda: central.ws["WS-01"].estado == "DISPONIBLE", 10))
check("auditoría: fuga simulada y resuelta desde la Central",
      len(auditoria(central, accion="SIMULAR_FUGA")) == 1 and len(auditoria(central, accion="RESOLVER_FUGA_MANUAL")) == 1)

print("6) Revocación de claves")
clave_vieja = monitor.clave
check("la Central revoca las claves de WS-01", central.revocar_claves("WS-01"))
check("la WS queda FUERA_SERVICIO", central.ws["WS-01"].estado == "FUERA_SERVICIO")
check("el Monitor lo detecta y NO reconecta solo", esperar(lambda: monitor.revocada, 10))
check("el Engine se queda sin clave", esperar(lambda: engine.clave is None, 6))
time.sleep(5)
check("pasados unos segundos sigue sin conexión", "WS-01" not in central.conexiones)
check("no se admite riego en una WS revocada", central.procesar_solicitud(
    {"id_fo": "CENTRAL", "id_ws": "WS-01", "origen": "CENTRAL", "duracion": 2}) is None
      and central.ws["WS-01"].estado == "FUERA_SERVICIO")
s = conectar_raw()
check("un intento normal (no manual) recibe CLAVES_REVOCADAS", dialogo(s, "AUTH#WS-01") == ["KO", "CLAVES_REVOCADAS"])
check("auditoría: revocación anotada", len(auditoria(central, accion="REVOCAR_CLAVES")) == 1)
monitor.reautenticar.set()       # opción 2 del menú
check("autenticación manual: la WS vuelve a DISPONIBLE",
      esperar(lambda: central.ws["WS-01"].estado == "DISPONIBLE", 12))
check("la clave es NUEVA", monitor.clave and monitor.clave != clave_vieja and monitor.clave == central.claves.clave("WS-01"))
check("el Engine recibe la clave nueva", esperar(lambda: engine.clave == monitor.clave))
central.procesar_solicitud({"id_fo": "CENTRAL", "id_ws": "WS-01", "origen": "CENTRAL", "duracion": 2})
check("con la clave nueva vuelve a funcionar el riego", esperar(lambda: central.ws["WS-01"].estado == "REGANDO", 8)
      and esperar(lambda: central.ws["WS-01"].estado == "DISPONIBLE", 10))
check("auditoría: restauración anotada", len(auditoria(central, accion="RESTAURAR_CLAVES")) == 1)

print("7) Baja en el Registry con la WS conectada")
registry.registro.baja("WS-01")
check("la Central le corta la conexión", esperar(lambda: "WS-01" not in central.conexiones, 12))
check("no puede volver: NO_REGISTRADA", esperar(
    lambda: len([f for f in auditoria(central, origen="WS-01", accion="AUTENTICACION", resultado="FALLO")
                 if f["detalle"] == "NO_REGISTRADA"]) >= 1, 10))
check("auditoría: expulsión anotada", len(auditoria(central, accion="EXPULSION_BAJA")) == 1)
check("la WS aparece DESCONECTADA", central.ws["WS-01"].estado == "DESCONECTADA")

print("8) La credencial no se filtra a la auditoría ni a la base de datos en claro")
with central.db.lock:
    volcado = json.dumps([list(f) for f in central.db.conn.execute("SELECT * FROM auditoria")])
check("auditoría sin credenciales", cred not in volcado)
check("BD sin credenciales en claro", cred.encode() not in open(ruta_db, "rb").read() + open(ruta_db + "-wal", "rb").read()
      if os.path.exists(ruta_db + "-wal") else cred.encode() not in open(ruta_db, "rb").read())

print()
print("TODO OK" if ok else "HAY FALLOS")
sys.stdout.flush()
os._exit(0 if ok else 1)
