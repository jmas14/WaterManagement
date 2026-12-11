"""
seguridad - Piezas de seguridad compartidas por WM_Registry, WM_Central y los Monitores.

  - Clave maestra: protege los secretos que se guardan en SQLite (nada va en claro en disco).
  - Cifrado de secretos: AES-256-GCM (cifra y además detecta cualquier manipulación).
  - Certificado autofirmado para el HTTPS del Registry.
  - Auditoría: registro estructurado de eventos de seguridad y de operación.
  - Autenticación de las WS y cifrado de sus mensajes (sockets y Kafka) con una clave única por WS.

Dependencia: cryptography (pip install cryptography).
"""

import base64
import datetime
import hmac
import ipaddress
import json
import os
import threading
import time

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from cryptography.x509.oid import NameOID


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] [SEGURIDAD] {msg}", flush=True)


def b64(datos: bytes) -> str:
    return base64.urlsafe_b64encode(datos).decode("ascii")


def deb64(texto: str) -> bytes:
    return base64.urlsafe_b64decode(texto.encode("ascii"))


# =========================================================
# CLAVE MAESTRA Y SECRETOS EN REPOSO
# =========================================================

def cargar_clave_maestra(ruta_db: str) -> bytes:
    """Clave de 32 bytes con la que se cifran los secretos guardados en SQLite.

    Orden: variable de entorno WM_MASTER_KEY (base64) o, si no existe, un fichero
    master.key junto a la base de datos (se crea la primera vez, con permisos 600).
    Ese fichero NO debe subirse a GitHub (está en .gitignore).
    """
    valor = os.environ.get("WM_MASTER_KEY", "").strip()
    if valor:
        clave = deb64(valor)
        if len(clave) != 32:
            raise ValueError("WM_MASTER_KEY debe ser una clave de 32 bytes en base64")
        return clave
    ruta = os.path.join(os.path.dirname(os.path.abspath(ruta_db)), "master.key")
    try:
        with open(ruta, "rb") as f:
            clave = deb64(f.read().decode("ascii").strip())
        if len(clave) == 32:
            return clave
    except (OSError, ValueError):
        pass
    clave = os.urandom(32)
    fd = os.open(ruta, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(b64(clave))
    log(f"Clave maestra nueva creada en {ruta}")
    return clave


def cifrar_secreto(clave_maestra: bytes, texto: str, contexto: str = "") -> str:
    """AES-256-GCM. El 'contexto' (p. ej. el ID de la WS) queda ligado al cifrado: si alguien
    copia el secreto de una WS a otra fila, el descifrado falla."""
    nonce = os.urandom(12)
    cifrado = AESGCM(clave_maestra).encrypt(nonce, texto.encode("utf-8"), contexto.encode("utf-8"))
    return b64(nonce + cifrado)


def descifrar_secreto(clave_maestra: bytes, token: str, contexto: str = "") -> str:
    crudo = deb64(token)
    return AESGCM(clave_maestra).decrypt(crudo[:12], crudo[12:], contexto.encode("utf-8")).decode("utf-8")


# =========================================================
# CERTIFICADO AUTOFIRMADO
# =========================================================

def generar_certificado(carpeta: str, nombres: list, dias: int = 825):
    """Crea registry.key y registry.crt en 'carpeta' (si no existen) y devuelve sus rutas.

    'nombres' son los nombres DNS o IPs por los que se accede al Registry (van en el
    certificado como SubjectAltName). La clave privada se guarda con permisos 600.
    """
    os.makedirs(carpeta, exist_ok=True)
    ruta_crt, ruta_key = os.path.join(carpeta, "registry.crt"), os.path.join(carpeta, "registry.key")
    if os.path.exists(ruta_crt) and os.path.exists(ruta_key):
        return ruta_crt, ruta_key
    clave = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    sujeto = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "WM_Registry"),
                        x509.NameAttribute(NameOID.ORGANIZATION_NAME, "WaterManagement")])
    alt = []
    for n in nombres:
        try:
            alt.append(x509.IPAddress(ipaddress.ip_address(n)))
        except ValueError:
            alt.append(x509.DNSName(n))
    ahora = datetime.datetime.now(datetime.timezone.utc)
    cert = (x509.CertificateBuilder()
            .subject_name(sujeto).issuer_name(sujeto)
            .public_key(clave.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(ahora - datetime.timedelta(minutes=5))
            .not_valid_after(ahora + datetime.timedelta(days=dias))
            .add_extension(x509.SubjectAlternativeName(alt), critical=False)
            .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
            .add_extension(x509.KeyUsage(digital_signature=True, key_encipherment=True, key_cert_sign=True,
                                         content_commitment=False, data_encipherment=False, key_agreement=False,
                                         crl_sign=False, encipher_only=False, decipher_only=False), critical=True)
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(clave.public_key()), critical=False)
            .sign(clave, hashes.SHA256()))
    fd = os.open(ruta_key, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(clave.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                    serialization.NoEncryption()))
    with open(ruta_crt, "wb") as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))
    huella = cert.fingerprint(hashes.SHA256()).hex(":").upper()
    log(f"Certificado creado en {ruta_crt} (válido {dias} días). Huella SHA-256: {huella}")
    return ruta_crt, ruta_key


# =========================================================
# AUDITORÍA
# =========================================================

TABLA_AUDITORIA = """
    CREATE TABLE IF NOT EXISTS auditoria (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts TEXT NOT NULL,
        origen TEXT NOT NULL,
        ip TEXT,
        accion TEXT NOT NULL,
        resultado TEXT NOT NULL,
        detalle TEXT
    )"""


class Auditoria:
    """Registro de auditoría estructurado: una fila en SQLite y una línea JSON en un fichero.

    Campos: fecha y hora, quién (origen), desde dónde (ip), qué acción, resultado
    (OK, FALLO, ALERTA) y descripción o parámetros.
    """

    def __init__(self, conn, lock, ruta_jsonl=None):
        self.conn, self.lock, self.ruta_jsonl = conn, lock, ruta_jsonl
        self._fichero = threading.Lock()
        with self.lock, self.conn:
            self.conn.execute(TABLA_AUDITORIA)

    def registrar(self, origen, accion, resultado="OK", detalle="", ip=None):
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        with self.lock, self.conn:
            self.conn.execute("INSERT INTO auditoria (ts, origen, ip, accion, resultado, detalle) VALUES (?,?,?,?,?,?)",
                              (ts, origen, ip, accion, resultado, detalle))
        if self.ruta_jsonl:
            linea = json.dumps({"ts": ts, "origen": origen, "ip": ip, "accion": accion,
                                "resultado": resultado, "detalle": detalle}, ensure_ascii=False)
            try:
                with self._fichero, open(self.ruta_jsonl, "a", encoding="utf-8") as f:
                    f.write(linea + "\n")
            except OSError:
                pass       # un fallo al escribir el fichero no debe tumbar el servicio


# =========================================================
# CLAVE POR WS, AUTENTICACIÓN Y CANAL CIFRADO
# =========================================================
#
# Cada WS tiene una credencial secreta que le da el Registry al darse de alta. De ella se
# DERIVA la clave de cifrado de esa WS (HKDF-SHA256), de modo que nunca viaja por la red:
# la WS la calcula con su credencial y la Central con la que el Registry dejó guardada.
# La versión sube cada vez que se revocan las claves, y con ella cambia la clave derivada.

def derivar_clave(credencial: str, id_ws: str, version: int) -> bytes:
    """Clave AES-256 única de esa WS (y de esa versión)."""
    return HKDF(algorithm=hashes.SHA256(), length=32, salt=b"WaterManagement-v1",
                info=f"clave-ws|{id_ws}|{version}".encode("utf-8")).derive(credencial.encode("utf-8"))


def prueba(credencial: str, *partes) -> str:
    """HMAC-SHA256 de las partes con la credencial: demuestra que se conoce el secreto sin enviarlo."""
    return hmac.new(credencial.encode("utf-8"), "|".join(str(p) for p in partes).encode("utf-8"),
                    "sha256").hexdigest()


def prueba_valida(esperada: str, recibida: str) -> bool:
    return hmac.compare_digest(esperada.encode("utf-8"), str(recibida).encode("utf-8"))


def reto_nuevo() -> str:
    return b64(os.urandom(16))


class ErrorCanal(Exception):
    """Mensaje cifrado manipulado, con otra clave, repetido o fuera de orden."""


class CanalCifrado:
    """Canal cifrado de un socket Monitor <-> Central (AES-256-GCM).

    - GCM cifra y autentica: si alguien cambia un solo bit, el descifrado falla.
    - Cada mensaje lleva un número de secuencia dentro de lo cifrado: uno repetido o atrasado se rechaza.
    - El rol (M = Monitor, C = Central) va como dato autenticado: un mensaje no se puede devolver al emisor.
    """

    def __init__(self, clave: bytes, id_ws: str, rol: str):
        self.aes, self.id_ws, self.rol = AESGCM(clave), id_ws, rol
        self.enviados = 0
        self.recibidos = 0
        self._lock = threading.Lock()

    def _aad(self, emisor):
        return f"{self.id_ws}|socket|{emisor}".encode("utf-8")

    def cifrar(self, texto: str) -> str:
        with self._lock:
            self.enviados += 1
            plano = f"{self.enviados}#{texto}".encode("utf-8")
        nonce = os.urandom(12)
        return b64(nonce + self.aes.encrypt(nonce, plano, self._aad(self.rol)))

    def descifrar(self, paquete: str) -> str:
        emisor = "C" if self.rol == "M" else "M"
        try:
            crudo = deb64(paquete)
            plano = self.aes.decrypt(crudo[:12], crudo[12:], self._aad(emisor)).decode("utf-8")
        except Exception:
            raise ErrorCanal("mensaje no auténtico (clave incorrecta o manipulado)")
        secuencia, _, texto = plano.partition("#")
        if not secuencia.isdigit() or int(secuencia) <= self.recibidos:
            raise ErrorCanal("mensaje repetido o fuera de orden")
        self.recibidos = int(secuencia)
        return texto


class EnlaceKafka:
    """Cifra y descifra los mensajes JSON de un topic de Kafka entre una WS y la Central.

    El mensaje viaja como {"tipo": "CIFRADO", "ws": id, "e": <AES-GCM en base64>}. Dentro va el
    JSON original y un contador creciente (semilla: la hora, para que no se repita tras reiniciar):
    un mensaje ya visto se rechaza. 'canal' (p. ej. "telemetria") va como dato autenticado.
    """

    def __init__(self, canal: str):
        self.canal = canal
        self._contador = time.time_ns()
        self._ultimo = {}
        self._lock = threading.Lock()

    def _aad(self, id_ws):
        return f"{id_ws}|kafka|{self.canal}".encode("utf-8")

    def cifrar(self, clave: bytes, id_ws: str, mensaje: dict) -> dict:
        with self._lock:
            self._contador += 1
            n = self._contador
        plano = json.dumps({"n": n, "m": mensaje}, ensure_ascii=False).encode("utf-8")
        nonce = os.urandom(12)
        return {"tipo": "CIFRADO", "ws": id_ws,
                "e": b64(nonce + AESGCM(clave).encrypt(nonce, plano, self._aad(id_ws)))}

    def descifrar(self, clave: bytes, id_ws: str, sobre: dict) -> dict:
        try:
            crudo = deb64(sobre["e"])
            interno = json.loads(AESGCM(clave).decrypt(crudo[:12], crudo[12:], self._aad(id_ws)).decode("utf-8"))
            n, mensaje = interno["n"], interno["m"]
        except Exception:
            raise ErrorCanal("mensaje de Kafka no auténtico (clave incorrecta o manipulado)")
        with self._lock:
            if n <= self._ultimo.get(id_ws, 0):
                raise ErrorCanal("mensaje de Kafka repetido")
            self._ultimo[id_ws] = n
        if not isinstance(mensaje, dict):
            raise ErrorCanal("contenido no válido")
        return mensaje


TABLAS_CLAVES = """
    CREATE TABLE IF NOT EXISTS registro_ws (
        id TEXT PRIMARY KEY,
        ubicacion TEXT NOT NULL,
        secreto_cif TEXT NOT NULL,
        alta TEXT NOT NULL,
        modificada TEXT
    );
    CREATE TABLE IF NOT EXISTS claves_ws (
        id TEXT PRIMARY KEY,
        version INTEGER NOT NULL DEFAULT 1,
        revocada INTEGER NOT NULL DEFAULT 0,
        cambiada TEXT
    );"""


class GestorClaves:
    """Lo que la Central sabe de las claves: quién está registrado, su clave actual y las revocaciones.

    Lee las credenciales de la tabla registro_ws (la misma base de datos que usa el Registry) y
    las descifra con la clave maestra. La Central nunca guarda las claves derivadas: las calcula.
    """

    def __init__(self, conn, lock, ruta_db):
        self.conn, self.lock = conn, lock
        self.maestra = cargar_clave_maestra(ruta_db)
        with self.lock:
            self.conn.execute("PRAGMA busy_timeout=10000")
        with self.lock, self.conn:
            self.conn.executescript(TABLAS_CLAVES)
        self._cache = {}     # id -> (secreto_cif, version, clave)

    def registrada(self, id_ws) -> bool:
        with self.lock:
            return self.conn.execute("SELECT 1 FROM registro_ws WHERE id=?", (id_ws,)).fetchone() is not None

    def ubicacion(self, id_ws):
        with self.lock:
            fila = self.conn.execute("SELECT ubicacion FROM registro_ws WHERE id=?", (id_ws,)).fetchone()
        return fila[0] if fila else None

    def _secreto(self, id_ws):
        """(credencial en claro, secreto cifrado) o (None, None) si la WS no está registrada."""
        with self.lock:
            fila = self.conn.execute("SELECT secreto_cif FROM registro_ws WHERE id=?", (id_ws,)).fetchone()
        if fila is None:
            return None, None
        try:
            return descifrar_secreto(self.maestra, fila[0], id_ws), fila[0]
        except Exception:
            log(f"No puedo descifrar la credencial de {id_ws}: ¿clave maestra distinta a la del Registry?")
            return None, None

    def credencial(self, id_ws):
        return self._secreto(id_ws)[0]

    def estado(self, id_ws):
        """(versión, revocada) de las claves de la WS."""
        with self.lock:
            fila = self.conn.execute("SELECT version, revocada FROM claves_ws WHERE id=?", (id_ws,)).fetchone()
        return (fila[0], bool(fila[1])) if fila else (1, False)

    def revocadas(self):
        with self.lock:
            return {f[0] for f in self.conn.execute("SELECT id FROM claves_ws WHERE revocada=1")}

    def clave(self, id_ws):
        """Clave de cifrado vigente de la WS, o None si no está registrada o está revocada."""
        version, revocada = self.estado(id_ws)
        if revocada:
            return None
        credencial, cif = self._secreto(id_ws)
        if credencial is None:
            return None
        guardada = self._cache.get(id_ws)
        if guardada and guardada[0] == cif and guardada[1] == version:
            return guardada[2]
        clave = derivar_clave(credencial, id_ws, version)
        self._cache[id_ws] = (cif, version, clave)
        return clave

    def revocar(self, id_ws):
        """Invalida la clave actual: sube la versión y marca la WS como revocada."""
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT INTO claves_ws (id, version, revocada, cambiada) VALUES (?, 2, 1, ?) "
                "ON CONFLICT(id) DO UPDATE SET version = version + 1, revocada = 1, cambiada = ?",
                (id_ws, time.strftime("%Y-%m-%d %H:%M:%S"), time.strftime("%Y-%m-%d %H:%M:%S")))
        self._cache.pop(id_ws, None)

    def rehabilitar(self, id_ws):
        """La WS se ha vuelto a autenticar a mano: se le permite usar la clave nueva."""
        with self.lock, self.conn:
            self.conn.execute("UPDATE claves_ws SET revocada=0, cambiada=? WHERE id=?",
                              (time.strftime("%Y-%m-%d %H:%M:%S"), id_ws))
