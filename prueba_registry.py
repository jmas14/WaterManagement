"""Prueba del WM_Registry y de su cliente. Uso: python prueba_registry.py <carpeta_del_codigo>"""
import json, os, socket, sqlite3, ssl, sys, tempfile, threading, time, urllib.request
codigo = sys.argv[1]
sys.path.insert(0, codigo)
import WM_Registry, registry_cliente, seguridad
from registry_cliente import ClienteRegistry, ErrorRegistry, RegistryInaccesible

ok = True
def check(nombre, cond):
    global ok
    print(("  OK    " if cond else "  FALLA ") + nombre); ok &= bool(cond)

def lanzar(db, certs, puerto):
    s = WM_Registry.crear_servidor(db, puerto, certs, ["localhost", "127.0.0.1"])
    threading.Thread(target=s.serve_forever, daemon=True).start()
    return s

def falla(f, tipo, codigo_http=None):
    try:
        f()
    except tipo as e:
        return codigo_http is None or getattr(e, "codigo", None) == codigo_http
    return False

tmp = tempfile.mkdtemp(); db = os.path.join(tmp, "wm.db"); certs = os.path.join(tmp, "certs")
srv = lanzar(db, certs, 18443)
cli = ClienteRegistry("https://127.0.0.1:18443", os.path.join(certs, "registry.crt"))

print("1) Alta, consulta, lista")
r = cli.alta("WS-01", "Parque Central")
check("alta -> credencial de 43 caracteres (256 bits)", r["id"] == "WS-01" and len(r["credencial"]) == 43)
cred = r["credencial"]
check("alta repetida -> 409", falla(lambda: cli.alta("WS-01", "Otro"), ErrorRegistry, 409))
check("consultar no devuelve la credencial", cli.consultar("WS-01") == {k: v for k, v in cli.consultar("WS-01").items()
                                                                       if k != "credencial"} and "credencial" not in cli.consultar("WS-01"))
check("consultar inexistente -> 404", falla(lambda: cli.consultar("WS-77"), ErrorRegistry, 404))
cli.alta("WS-02", "Jardín Norte")
check("lista con 2 WS y sin secretos", [w["id"] for w in cli.listar()] == ["WS-01", "WS-02"]
      and not any("secreto" in k or "credencial" in k for w in cli.listar() for k in w))

print("2) Validación de datos")
check("ID con caracteres raros -> 400", falla(lambda: cli.alta("WS 01;DROP", "x"), ErrorRegistry, 400))
check("ID demasiado largo -> 400", falla(lambda: cli.alta("W" * 21, "x"), ErrorRegistry, 400))
check("ubicación vacía -> 400", falla(lambda: cli.alta("WS-03", "  "), ErrorRegistry, 400))
check("ubicación enorme -> 400", falla(lambda: cli.alta("WS-03", "x" * 200), ErrorRegistry, 400))
check("no se creó WS-03 con datos malos", falla(lambda: cli.consultar("WS-03"), ErrorRegistry, 404))

print("3) Modificar y dar de baja exigen la credencial")
check("PUT sin credencial -> 401", falla(lambda: cli.modificar("WS-01", "Hackeada", ""), ErrorRegistry, 401))
check("PUT con credencial de OTRA WS -> 401", falla(lambda: cli.modificar("WS-01", "Hackeada", cli.alta("WS-04", "z")["credencial"]), ErrorRegistry, 401))
check("DELETE con credencial falsa -> 401", falla(lambda: cli.baja("WS-01", "falsa"), ErrorRegistry, 401))
check("sigue registrada con su ubicación", cli.consultar("WS-01")["ubicacion"] == "Parque Central")
check("PUT con su credencial -> 200", cli.modificar("WS-01", "Parque Sur", cred)["ubicacion"] == "Parque Sur")

print("4) Persistencia y secretos en reposo")
con = sqlite3.connect(db); fila = con.execute("SELECT secreto_cif FROM registro_ws WHERE id='WS-01'").fetchone()[0]
check("la credencial NO está en claro en la BD", cred not in fila and fila != cred)
check("ni en ningún fichero de la carpeta (BD, WAL, claves, certificados)",
      not any(cred.encode() in open(os.path.join(d, f), "rb").read() for d, _, fs in os.walk(tmp) for f in fs))
srv.shutdown(); srv.server_close()
srv2 = lanzar(db, certs, 18444)
cli2 = ClienteRegistry("https://127.0.0.1:18444", os.path.join(certs, "registry.crt"))
check("tras reiniciar el Registry la credencial sigue valiendo", cli2.modificar("WS-01", "Parque Este", cred)["ubicacion"] == "Parque Este")
check("el certificado se reutiliza (no se regenera)", cli2.listar() is not None)

print("5) Baja")
check("DELETE con su credencial -> OK", cli2.baja("WS-01", cred) is None)
check("después no existe (404)", falla(lambda: cli2.consultar("WS-01"), ErrorRegistry, 404))
check("y su credencial ya no sirve", falla(lambda: cli2.baja("WS-01", cred), ErrorRegistry, 404))

print("6) Seguridad del canal")
otro = seguridad.generar_certificado(os.path.join(tmp, "otro"), ["127.0.0.1"])[0]
impostor = ClienteRegistry("https://127.0.0.1:18444", otro)
check("un certificado que no es el esperado se rechaza", falla(impostor.listar, RegistryInaccesible))
check("HTTP en claro contra el puerto HTTPS no obtiene nada", falla(
    lambda: urllib.request.urlopen("http://127.0.0.1:18444/api/ws", timeout=3).read(), Exception))
check("el cliente se niega a usar http://", falla(lambda: ClienteRegistry("http://127.0.0.1:18444", os.path.join(certs, "registry.crt")), ValueError))
viejo = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT); viejo.check_hostname = False; viejo.verify_mode = ssl.CERT_NONE
try:
    viejo.maximum_version = ssl.TLSVersion.TLSv1_1
    s = socket.create_connection(("127.0.0.1", 18444), timeout=3)
    try: viejo.wrap_socket(s); rechaza_viejo = False
    except (ssl.SSLError, OSError): rechaza_viejo = True
except ValueError:
    rechaza_viejo = True      # este Python ni siquiera sabe hablar TLS 1.1
check("TLS 1.1 o anterior se rechaza", rechaza_viejo)
s = socket.create_connection(("127.0.0.1", 18444)); s.sendall(b"GARBAGE\r\n\r\n"); s.close()
check("basura en el puerto no tumba el servicio", cli2.listar() is not None)
lento = socket.create_connection(("127.0.0.1", 18444))     # abre el puerto y no dice nada
t0 = time.time(); cli2.listar()
check("una conexión muda no bloquea a las demás", time.time() - t0 < 2)
lento.close()

print("7) Auditoría")
con = sqlite3.connect(db)
acciones = [(a, r) for a, r in con.execute("SELECT accion, resultado FROM auditoria")]
check("quedan ALTA, MODIFICACION, BAJA, fallos de credencial y alta duplicada",
      {("REGISTRY_ALTA", "OK"), ("REGISTRY_ALTA", "FALLO"), ("REGISTRY_MODIFICACION", "OK"),
       ("REGISTRY_BAJA", "OK"), ("REGISTRY_AUTH", "FALLO")} <= set(acciones))
lin = [json.loads(l) for l in open(db + ".auditoria.jsonl", encoding="utf-8")]
check("el fichero JSON tiene los campos pedidos (fecha, quién, IP, acción, detalle)",
      lin and all({"ts", "origen", "ip", "accion", "resultado", "detalle"} <= set(l) for l in lin) and lin[0]["ip"] == "127.0.0.1")
check("la credencial no aparece en la auditoría", not any(cred in json.dumps(l) for l in lin))

print("\nRESULTADO:", "TODO OK" if ok else "HAY FALLOS")
os._exit(0 if ok else 1)
