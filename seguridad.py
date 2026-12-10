"""
seguridad - Piezas de seguridad compartidas por WM_Registry, WM_Central y los Monitores.

  - Clave maestra: protege los secretos que se guardan en SQLite (nada va en claro en disco).
  - Cifrado de secretos: AES-256-GCM (cifra y además detecta cualquier manipulación).
  - Certificado autofirmado para el HTTPS del Registry.
  - Auditoría: registro estructurado de eventos de seguridad y de operación.

Dependencia: cryptography (pip install cryptography).
"""

import base64
import datetime
import ipaddress
import json
import os
import threading
import time

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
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
