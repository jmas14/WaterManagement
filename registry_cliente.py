"""
registry_cliente - Cliente HTTPS del WM_Registry (lo usa el Monitor y también sirve desde la terminal).

Solo confía en UN certificado: el registry.crt que se le da (certificate pinning). Así, aunque la IP
del servidor cambie o alguien se haga pasar por él, el Monitor no le entrega nada a un impostor.

Desde la terminal:
  python registry_cliente.py https://54.205.133.6:8443 --cert registry.crt alta WS-01 "Parque Central"
  python registry_cliente.py https://54.205.133.6:8443 --cert registry.crt consultar WS-01
  python registry_cliente.py https://54.205.133.6:8443 --cert registry.crt baja WS-01 --credencial XXXX
"""

import argparse
import json
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request

TIMEOUT = 5


class ErrorRegistry(Exception):
    """El Registry ha respondido con un error (409 ya registrada, 401 credencial, 404...)."""

    def __init__(self, codigo, mensaje):
        super().__init__(f"{codigo}: {mensaje}")
        self.codigo, self.mensaje = codigo, mensaje


class RegistryInaccesible(Exception):
    """No se ha podido hablar con el Registry (red caída, certificado que no es el esperado...)."""


class ClienteRegistry:
    def __init__(self, url, cert):
        self.url = url.rstrip("/")
        if not self.url.startswith("https://"):
            raise ValueError("El Registry solo se usa por HTTPS")
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.verify_mode = ssl.CERT_REQUIRED
        ctx.load_verify_locations(cafile=cert)      # el único certificado de confianza
        ctx.check_hostname = False                  # se confía por el certificado, no por la IP (que puede cambiar)
        ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT
        self.ctx = ctx

    def _peticion(self, metodo, ruta, cuerpo=None, credencial=None):
        datos = json.dumps(cuerpo).encode("utf-8") if cuerpo is not None else None
        req = urllib.request.Request(self.url + ruta, data=datos, method=metodo)
        req.add_header("Accept", "application/json")
        if datos is not None:
            req.add_header("Content-Type", "application/json")
        if credencial:
            req.add_header("Authorization", "Bearer " + credencial)
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT, context=self.ctx) as r:
                texto = r.read().decode("utf-8")
                return json.loads(texto) if texto.strip() else None
        except urllib.error.HTTPError as e:
            try:
                mensaje = json.loads(e.read().decode("utf-8")).get("error", "")
            except (ValueError, UnicodeDecodeError):
                mensaje = ""
            raise ErrorRegistry(e.code, mensaje or e.reason)
        except urllib.error.URLError as e:
            motivo = e.reason
            if isinstance(motivo, ssl.SSLCertVerificationError):
                raise RegistryInaccesible("el certificado del Registry NO es el esperado: no me fío")
            raise RegistryInaccesible(f"no puedo conectar con el Registry ({motivo})")
        except (OSError, ssl.SSLError) as e:
            raise RegistryInaccesible(f"no puedo conectar con el Registry ({e})")

    def alta(self, id_ws, ubicacion):
        """Devuelve {"id","ubicacion","credencial"}. La credencial solo se ve ahora: hay que guardarla."""
        return self._peticion("POST", "/api/ws", {"id": id_ws, "ubicacion": ubicacion})

    def consultar(self, id_ws):
        return self._peticion("GET", "/api/ws/" + urllib.parse.quote(id_ws))

    def listar(self):
        return self._peticion("GET", "/api/ws")

    def modificar(self, id_ws, ubicacion, credencial):
        return self._peticion("PUT", "/api/ws/" + urllib.parse.quote(id_ws), {"ubicacion": ubicacion}, credencial)

    def baja(self, id_ws, credencial):
        return self._peticion("DELETE", "/api/ws/" + urllib.parse.quote(id_ws), credencial=credencial)


def main():
    parser = argparse.ArgumentParser(description="Cliente del WM_Registry")
    parser.add_argument("url")
    parser.add_argument("--cert", default="registry.crt")
    parser.add_argument("orden", choices=["alta", "consultar", "listar", "modificar", "baja"])
    parser.add_argument("id_ws", nargs="?")
    parser.add_argument("ubicacion", nargs="?")
    parser.add_argument("--credencial")
    a = parser.parse_args()
    cliente = ClienteRegistry(a.url, a.cert)
    try:
        if a.orden == "alta":
            r = cliente.alta(a.id_ws, a.ubicacion)
        elif a.orden == "consultar":
            r = cliente.consultar(a.id_ws)
        elif a.orden == "listar":
            r = cliente.listar()
        elif a.orden == "modificar":
            r = cliente.modificar(a.id_ws, a.ubicacion, a.credencial)
        else:
            r = cliente.baja(a.id_ws, a.credencial)
    except (ErrorRegistry, RegistryInaccesible) as e:
        print("ERROR:", e, file=sys.stderr)
        sys.exit(1)
    print(json.dumps(r, indent=2, ensure_ascii=False) if r is not None else "OK")


if __name__ == "__main__":
    main()
