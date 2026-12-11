"""
Pruebas de las piezas de seguridad (autenticación y cifrado). Uso: python prueba_seguridad.py
No necesita Kafka ni red: usa una base de datos temporal.
"""

import os
import sqlite3
import tempfile
import threading

import seguridad as seg

fallos = 0


def comprobar(nombre, condicion):
    global fallos
    print(("  OK   " if condicion else "  FALLO ") + nombre)
    if not condicion:
        fallos += 1


def lanza(excepcion, f, *a):
    try:
        f(*a)
    except excepcion:
        return True
    except Exception:
        return False
    return False


print("Claves derivadas")
k1 = seg.derivar_clave("credencial-A", "WS-01", 1)
comprobar("32 bytes (AES-256)", len(k1) == 32)
comprobar("determinista: misma entrada, misma clave", k1 == seg.derivar_clave("credencial-A", "WS-01", 1))
comprobar("otra WS -> otra clave", k1 != seg.derivar_clave("credencial-A", "WS-02", 1))
comprobar("otra credencial -> otra clave", k1 != seg.derivar_clave("credencial-B", "WS-01", 1))
comprobar("otra versión (revocación) -> otra clave", k1 != seg.derivar_clave("credencial-A", "WS-01", 2))

print("Prueba de conocimiento (HMAC)")
reto = seg.reto_nuevo()
p = seg.prueba("credencial-A", reto, "WS-01")
comprobar("la misma credencial da la misma prueba", seg.prueba_valida(p, seg.prueba("credencial-A", reto, "WS-01")))
comprobar("otra credencial no vale", not seg.prueba_valida(p, seg.prueba("credencial-B", reto, "WS-01")))
comprobar("otro reto no vale (anti-repetición)", not seg.prueba_valida(p, seg.prueba("credencial-A", seg.reto_nuevo(), "WS-01")))
comprobar("la credencial no aparece en la prueba", "credencial-A" not in p)
comprobar("los retos no se repiten", len({seg.reto_nuevo() for _ in range(200)}) == 200)

print("Canal cifrado de sockets")
m, c = seg.CanalCifrado(k1, "WS-01", "M"), seg.CanalCifrado(k1, "WS-01", "C")
paquete = m.cifrar("REG#WS-01#Parque#OK")
comprobar("el paquete no contiene el texto en claro", "Parque" not in paquete and "REG" not in paquete)
comprobar("la Central lo descifra", c.descifrar(paquete) == "REG#WS-01#Parque#OK")
comprobar("el mismo texto cifrado dos veces da paquetes distintos", m.cifrar("VIVO#WS-01") != m.cifrar("VIVO#WS-01"))
comprobar("repetir un paquete ya recibido se rechaza", lanza(seg.ErrorCanal, c.descifrar, paquete))
p2 = m.cifrar("FUGA#WS-01")
manipulado = p2[:-3] + ("AAA" if p2[-3:] != "AAA" else "BBB")
comprobar("un paquete manipulado se rechaza", lanza(seg.ErrorCanal, c.descifrar, manipulado))
comprobar("el paquete bueno sigue valiendo tras el intento fallido", c.descifrar(p2) == "FUGA#WS-01")
otra = seg.CanalCifrado(seg.derivar_clave("credencial-B", "WS-01", 1), "WS-01", "C")
comprobar("con otra clave no se puede descifrar", lanza(seg.ErrorCanal, otra.descifrar, m.cifrar("X")))
reflejo = seg.CanalCifrado(k1, "WS-01", "M")
comprobar("un mensaje no se puede devolver a su emisor", lanza(seg.ErrorCanal, reflejo.descifrar, m.cifrar("Y")))
comprobar("basura no rompe nada", lanza(seg.ErrorCanal, c.descifrar, "esto no es base64 ni nada"))
ida = [m.cifrar(f"VIVO#{i}") for i in range(5)]
comprobar("llegan en orden", [c.descifrar(x) for x in ida] == [f"VIVO#{i}" for i in range(5)])
comprobar("uno atrasado se rechaza", lanza(seg.ErrorCanal, c.descifrar, ida[2]))
comprobar("las tramas no llevan STX/ETX/# (caben en el protocolo)",
          all(ch not in paquete for ch in "\x02\x03#"))

print("Canal cifrado de Kafka")
e1, e2 = seg.EnlaceKafka("telemetria"), seg.EnlaceKafka("telemetria")
msg = {"tipo": "RIEGO", "id_ws": "WS-01", "caudal": 9.5}
sobre = e1.cifrar(k1, "WS-01", msg)
comprobar("el sobre solo lleva tipo, ws y datos cifrados", set(sobre) == {"tipo", "ws", "e"} and sobre["tipo"] == "CIFRADO")
comprobar("no se ve el contenido", "RIEGO" not in str(sobre) and "9.5" not in str(sobre))
comprobar("se descifra igual que se envió", e2.descifrar(k1, "WS-01", sobre) == msg)
comprobar("un sobre repetido se rechaza", lanza(seg.ErrorCanal, e2.descifrar, k1, "WS-01", sobre))
comprobar("con la clave de otra WS no se descifra",
          lanza(seg.ErrorCanal, e2.descifrar, seg.derivar_clave("credencial-B", "WS-01", 1), "WS-01", e1.cifrar(k1, "WS-01", msg)))
comprobar("no vale para otra WS (el ID va autenticado)", lanza(seg.ErrorCanal, e2.descifrar, k1, "WS-02", e1.cifrar(k1, "WS-01", msg)))
comprobar("no vale en otro topic (el canal va autenticado)",
          lanza(seg.ErrorCanal, seg.EnlaceKafka("ordenes").descifrar, k1, "WS-01", e1.cifrar(k1, "WS-01", msg)))
tras_reinicio = seg.EnlaceKafka("telemetria")
comprobar("tras reiniciar el emisor los mensajes nuevos siguen valiendo",
          e2.descifrar(k1, "WS-01", tras_reinicio.cifrar(k1, "WS-01", msg)) == msg)

print("GestorClaves (con el esquema del Registry)")
with tempfile.TemporaryDirectory() as carpeta:
    ruta = os.path.join(carpeta, "wm.db")
    conn = sqlite3.connect(ruta, check_same_thread=False)
    cerrojo = threading.Lock()
    gc = seg.GestorClaves(conn, cerrojo, ruta)
    comprobar("clave maestra creada junto a la BD", os.path.exists(os.path.join(carpeta, "master.key")))
    comprobar("WS no registrada: no hay clave", gc.clave("WS-01") is None and not gc.registrada("WS-01"))
    with conn:   # lo que haría el Registry al dar de alta
        conn.execute("INSERT INTO registro_ws (id, ubicacion, secreto_cif, alta) VALUES (?,?,?,?)",
                     ("WS-01", "Parque", seg.cifrar_secreto(gc.maestra, "credencial-A", "WS-01"), "hoy"))
    comprobar("registrada: la Central deriva la MISMA clave que la WS", gc.clave("WS-01") == k1)
    comprobar("conoce la ubicación", gc.ubicacion("WS-01") == "Parque")
    gc.revocar("WS-01")
    comprobar("revocada: ya no hay clave", gc.clave("WS-01") is None and gc.estado("WS-01") == (2, True))
    comprobar("aparece en la lista de revocadas", gc.revocadas() == {"WS-01"})
    gc.rehabilitar("WS-01")
    comprobar("tras rehabilitar la clave es NUEVA (versión 2)", gc.clave("WS-01") == seg.derivar_clave("credencial-A", "WS-01", 2)
              and gc.clave("WS-01") != k1)
    gc.revocar("WS-01")
    comprobar("una segunda revocación sube otra versión", gc.estado("WS-01") == (3, True))
    with conn:
        conn.execute("DELETE FROM registro_ws WHERE id='WS-01'")
    comprobar("dada de baja en el Registry: ya no hay clave ni registro", gc.clave("WS-01") is None and not gc.registrada("WS-01"))
    conn.close()

print()
print("TODO OK" if fallos == 0 else f"{fallos} COMPROBACIONES FALLIDAS")
raise SystemExit(1 if fallos else 0)
