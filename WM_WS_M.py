"""
WM_WS_M - Monitor de la Watering Station.

Uso: python WM_WS_M.py <puerto_engine> <ip_central> <puerto_central> <id_ws> [ubicacion]
         [--registry https://IP:8443] [--cert registry.crt] [--credenciales .]

Hace de puente entre su Engine y la Central (todo por sockets, protocol.py):
  - Se registra en la Central con su ID, ubicación y salud actual
    (REG#<id_ws>#<ubicacion>#<OK|KO>). La Central valida el ID.
  - Solo cuando la Central lo ha confirmado acepta la conexión de su Engine.
  - Cada segundo le pregunta SALUD#<id_ws> al Engine (OK / KO).
  - Si el Engine responde KO, no responde o se cae, avisa a la Central con
    FUGA#<id_ws>; cuando vuelve a OK, con RESUELTO#<id_ws>.
  - Cada 3 s envía VIVO#<id_ws> para que la Central sepa que sigue conectado.
  - Si la Central se cae, reintenta la conexión cada 3 s y, al volver,
    se registra de nuevo y le reenvía el estado de avería.

Release 2 (seguridad):
  - Antes de nada hay que darse de alta en el Registry (menú, opción 1): devuelve una credencial
    secreta que se guarda en credenciales_<id>.json (no se sube a GitHub).
  - Al conectar, el Monitor se AUTENTICA con la Central por reto-respuesta (la credencial no viaja)
    y comprueba también que la Central es la de verdad.
  - Desde ahí todo lo que intercambian va cifrado (AES-256-GCM). La clave se calcula con la
    credencial, y el Monitor se la pasa a su Engine por el socket local para cifrar Kafka.
  - Si la Central revoca las claves, el Monitor deja de reconectar solo: hay que usar
    la opción 2 del menú (autenticarse) para obtener una clave nueva.
"""

import argparse
import json
import os
import socket
import threading
import time

import seguridad
from protocol import (ENQ, ACK, EOT, FinConversacion, recibir_byte,
                      recibir_mensaje, enviar_mensaje, unir, separar)
from registry_cliente import ClienteRegistry, ErrorRegistry, RegistryInaccesible

INTERVALO_SALUD = 1       # s entre comprobaciones al Engine
TIMEOUT_ENGINE = 3        # s máximos esperando la respuesta del Engine
INTERVALO_LATIDO = 3      # s entre VIVO a la Central
REINTENTO_CENTRAL = 3     # s entre intentos de reconexión con la Central


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] [MONITOR] {msg}", flush=True)


class RegistroRechazado(Exception):
    pass


class AutenticacionRechazada(Exception):
    """La Central no nos deja entrar. 'motivo' es el código que ha devuelto (o CENTRAL_FALSA)."""

    def __init__(self, motivo):
        super().__init__(motivo)
        self.motivo = motivo


class Monitor:
    def __init__(self, id_ws, ubicacion, ip_central, puerto_central, puerto_engine,
                 registry=None, cert="registry.crt", carpeta="."):
        self.id_ws = id_ws
        self.ubicacion = ubicacion
        self.ip_central = ip_central
        self.puerto_central = puerto_central
        self.puerto_engine = puerto_engine
        self.registry = registry                       # URL del Registry (https://IP:8443)
        self.cert = cert                               # certificado del Registry (el único en el que confiamos)
        self.ruta_credenciales = os.path.join(carpeta, f"credenciales_{id_ws}.json")
        self.credencial = self.cargar_credencial()
        self.canal = None            # canal cifrado con la Central (solo tras autenticarse)
        self.clave = None            # clave de cifrado de esta WS
        self.revocada = False        # la Central ha revocado las claves: no reconectamos solos
        self.reautenticar = threading.Event()   # lo activa la opción 2 del menú
        self.manual = False          # el próximo intento de autenticación lo ha pedido una persona
        self.desconectar = threading.Event()    # tras una baja: soltar la conexión
        self.clave_en_engine = None  # última clave que le hemos pasado al Engine
        self.central = None
        self.averia = True             # hasta que el Engine diga OK, la WS no está sana
        self.averia_informada = None   # último estado que conoce la Central
        self.registrada = threading.Event()

    # =====================================================
    # CENTRAL
    # =====================================================

    def cargar_credencial(self):
        try:
            with open(self.ruta_credenciales, encoding="utf-8") as f:
                datos = json.load(f)
            if datos.get("id") == self.id_ws and datos.get("credencial"):
                return datos["credencial"]
        except (OSError, ValueError):
            pass
        return None

    def guardar_credencial(self, credencial):
        fd = os.open(self.ruta_credenciales, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({"id": self.id_ws, "credencial": credencial}, f)
        self.credencial = credencial

    def borrar_credencial(self):
        try:
            os.remove(self.ruta_credenciales)
        except OSError:
            pass
        self.credencial = None
        self.clave = None

    def peticion_central(self, texto):
        """Envía una petición CIFRADA y devuelve la respuesta descifrada y separada en campos."""
        if not texto.startswith("VIVO"):
            log(f"-> CENTRAL {texto}")
        if not enviar_mensaje(self.central, unir("E", self.canal.cifrar(texto))):
            raise ConnectionError("la Central ha respondido NACK")
        respuesta = recibir_mensaje(self.central)
        if respuesta is None:
            raise ConnectionError("respuesta corrupta de la Central")
        partes = separar(respuesta)
        if partes[0] != "E" or len(partes) != 2:
            raise ConnectionError(f"la Central ha respondido sin cifrar ({respuesta})")
        claro = self.canal.descifrar(partes[1])      # ErrorCanal si no es auténtico
        if not texto.startswith("VIVO"):
            log(f"<- CENTRAL {claro}")
        return separar(claro)

    def _en_claro(self, texto):
        """Intercambio sin cifrar: solo se usa durante la autenticación."""
        if not enviar_mensaje(self.central, texto):
            raise ConnectionError("la Central ha respondido NACK")
        respuesta = recibir_mensaje(self.central)
        if respuesta is None:
            raise ConnectionError("respuesta corrupta de la Central")
        return separar(respuesta)

    def autenticar(self):
        """Reto-respuesta con la Central. Si todo va bien, deja listo el canal cifrado."""
        manual, self.manual = self.manual, False
        r = self._en_claro(unir("AUTH", self.id_ws, "MANUAL") if manual else unir("AUTH", self.id_ws))
        if r[0] != "RETO":
            raise AutenticacionRechazada(r[1] if len(r) > 1 else "SIN_MOTIVO")
        reto = r[1]
        r = self._en_claro(unir("RESP", seguridad.prueba(self.credencial, reto, self.id_ws)))
        if r[0] != "OK" or len(r) < 3:
            raise AutenticacionRechazada(r[1] if len(r) > 1 else "SIN_MOTIVO")
        version = r[1]
        # La Central también tiene que demostrar que conoce la credencial: si no, no es la nuestra
        if not version.isdigit() or not seguridad.prueba_valida(
                seguridad.prueba(self.credencial, "CENTRAL", reto, self.id_ws, version), r[2]):
            raise AutenticacionRechazada("CENTRAL_FALSA")
        self.clave = seguridad.derivar_clave(self.credencial, self.id_ws, int(version))
        self.canal = seguridad.CanalCifrado(self.clave, self.id_ws, "M")
        log(f"Autenticada con la Central (clave versión {version}). Comunicación cifrada")

    def conectar_central(self):
        self.central = socket.create_connection((self.ip_central, self.puerto_central), timeout=5)
        self.central.sendall(ENQ)
        if recibir_byte(self.central) != ACK:
            raise ConnectionError("la Central no ha aceptado la conexión")
        self.autenticar()
        averia = self.averia
        respuesta = self.peticion_central(unir("REG", self.id_ws, self.ubicacion,
                                               "KO" if averia else "OK"))
        if respuesta[0] != "OK":
            raise RegistroRechazado(respuesta[1] if len(respuesta) > 1 else "SIN_MOTIVO")
        self.averia_informada = averia
        self.revocada = False
        log(f"{self.id_ws} registrada y validada por la Central (estado {respuesta[2]})")
        self.registrada.set()

    def cerrar_central(self):
        if self.central:
            try:
                self.central.close()
            except OSError:
                pass
        self.central = None
        self.canal = None

    def hilo_central(self):
        """Único hilo que usa el socket de la Central: registro, avisos y latido."""
        ultimo_envio = 0
        avisado = None
        while True:
            try:
                if self.reautenticar.is_set() or self.desconectar.is_set():
                    if self.reautenticar.is_set():
                        self.manual, self.revocada = True, False
                    self.reautenticar.clear()
                    self.desconectar.clear()
                    self.cerrar_central()
                if self.credencial is None or self.revocada:
                    aviso = ("sin credenciales: date de alta con la opción 1 del menú" if self.credencial is None
                             else "claves revocadas por la Central: usa la opción 2 del menú para autenticarte")
                    if aviso != avisado:
                        log(f"No me conecto a la Central: {aviso}")
                        avisado = aviso
                    self.clave = None
                    self.cerrar_central()
                    time.sleep(1)
                    continue
                avisado = None
                if self.central is None:
                    self.conectar_central()
                    ultimo_envio = time.time()
                if self.averia != self.averia_informada:
                    averia = self.averia
                    if averia:
                        log("*** AVERÍA: aviso de FUGA a la Central ***")
                    self.peticion_central(unir("FUGA" if averia else "RESUELTO", self.id_ws))
                    self.averia_informada = averia
                    ultimo_envio = time.time()
                elif time.time() - ultimo_envio >= INTERVALO_LATIDO:
                    self.peticion_central(unir("VIVO", self.id_ws))
                    ultimo_envio = time.time()
                time.sleep(0.2)
            except AutenticacionRechazada as e:
                self.cerrar_central()
                self.clave = None
                if e.motivo == "CLAVES_REVOCADAS":
                    self.revocada = True
                    continue
                if e.motivo == "ID_INVALIDO":
                    log(f"La Central rechaza el ID '{self.id_ws}': ID_INVALIDO. Termino.")
                    os._exit(1)
                explicacion = {"NO_REGISTRADA": "la Central no tiene registrada esta WS (¿dada de baja?)",
                               "AUTH_FALLIDA": "la credencial no es válida",
                               "CENTRAL_FALSA": "¡la Central no ha demostrado conocer mi credencial! No me fío de ella"
                               }.get(e.motivo, e.motivo)
                log(f"Autenticación rechazada: {explicacion}. Reintento en {REINTENTO_CENTRAL} s")
                time.sleep(REINTENTO_CENTRAL)
            except RegistroRechazado as motivo:
                self.cerrar_central()
                if str(motivo) in ("ID_INVALIDO", "FORMATO_INCORRECTO"):
                    log(f"La Central rechaza el ID '{self.id_ws}': {motivo}. Termino.")
                    os._exit(1)  # sys.exit en un hilo solo terminaría el hilo
                log(f"Registro rechazado ({motivo}). Reintento en {REINTENTO_CENTRAL} s")
                time.sleep(REINTENTO_CENTRAL)
            except (FinConversacion, ConnectionError, OSError, seguridad.ErrorCanal) as e:
                if self.central is not None:
                    log(f"Conexión con la Central perdida ({e})")
                else:
                    log(f"No puedo conectar con la Central {self.ip_central}:{self.puerto_central} ({e}). "
                        f"Reintento en {REINTENTO_CENTRAL} s")
                self.cerrar_central()
                time.sleep(REINTENTO_CENTRAL)

    # =====================================================
    # ENGINE
    # =====================================================

    def esperar_engine(self, servidor):
        log(f"Esperando al Engine en el puerto {self.puerto_engine}...")
        while True:
            try:
                conn, addr = servidor.accept()
            except socket.timeout:
                continue
            try:
                conn.settimeout(TIMEOUT_ENGINE)
                if recibir_byte(conn) != ENQ:
                    log(f"{addr} no envió ENQ, cierro la conexión")
                    conn.close()
                    continue
                conn.sendall(ACK)
            except OSError:
                conn.close()
                continue
            log(f"Engine conectado desde {addr}")
            return conn

    def pasar_clave_al_engine(self, conn):
        """El Engine cifra sus mensajes de Kafka con la misma clave que usa el Monitor con la Central.
        Se la pasamos por este socket local (la misma máquina); si la clave se revoca, se la quitamos."""
        clave = self.clave
        if clave == self.clave_en_engine:
            return
        texto = seguridad.b64(clave) if clave else ""
        if enviar_mensaje(conn, unir("CLAVE", self.id_ws, texto)):
            respuesta = recibir_mensaje(conn)
            if respuesta and separar(respuesta)[0] == "OK":
                self.clave_en_engine = clave
                log("Clave de cifrado entregada al Engine" if clave else "Clave retirada al Engine")

    def vigilar_engine(self, conn):
        """Comprueba la salud del Engine cada segundo hasta que se cae."""
        fallos_seguidos = 0
        self.clave_en_engine = None
        while True:
            self.pasar_clave_al_engine(conn)
            if not enviar_mensaje(conn, unir("SALUD", self.id_ws)):
                fallos_seguidos += 1
            else:
                respuesta = recibir_mensaje(conn)
                estado = separar(respuesta)[0] if respuesta else None
                if estado in ("OK", "KO"):
                    fallos_seguidos = 0
                    if estado == "KO" and not self.averia:
                        log("El Engine informa de KO (fuga)")
                    if estado == "OK" and self.averia:
                        log("El Engine vuelve a estar OK")
                    self.averia = estado == "KO"
                else:
                    fallos_seguidos += 1
            if fallos_seguidos >= 3:
                log("El Engine no da respuestas válidas: lo trato como avería")
                self.averia = True
            time.sleep(INTERVALO_SALUD)

    # =====================================================
    # MENÚ
    # =====================================================

    def cliente_registry(self):
        if not self.registry:
            print("Arranca el Monitor con --registry https://IP:8443 para usar el Registry")
            return None
        try:
            return ClienteRegistry(self.registry, self.cert)
        except (OSError, ValueError) as e:
            print(f"No puedo usar el certificado del Registry '{self.cert}': {e}")
            return None

    def opcion_alta(self):
        if self.credencial:
            print(f"Ya tienes credenciales ({self.ruta_credenciales}). Para empezar de cero, primero la baja (3)")
            return
        cliente = self.cliente_registry()
        if cliente is None:
            return
        try:
            r = cliente.alta(self.id_ws, self.ubicacion)
        except ErrorRegistry as e:
            if e.codigo == 409:
                print(f"{self.id_ws} ya está dada de alta en el Registry y aquí no tengo su credencial "
                      f"(solo se muestra al darse de alta). Pide su baja al administrador.")
            else:
                print(f"El Registry ha rechazado el alta: {e}")
            return
        except RegistryInaccesible as e:
            print(f"Registry: {e}")
            return
        self.guardar_credencial(r["credencial"])
        log(f"Alta en el Registry correcta. Credencial guardada en {self.ruta_credenciales} "
            f"(no la compartas ni la subas a GitHub)")

    def opcion_baja(self):
        if not self.credencial:
            print("No estoy dada de alta (no hay credenciales)")
            return
        cliente = self.cliente_registry()
        if cliente is None:
            return
        if input(f"¿Dar de baja {self.id_ws} en el Registry? Esto no se puede deshacer (s/n): ").strip().lower() != "s":
            print("Baja cancelada")
            return
        try:
            cliente.baja(self.id_ws, self.credencial)
        except (ErrorRegistry, RegistryInaccesible) as e:
            print(f"No se ha podido dar de baja: {e}")
            return
        self.borrar_credencial()
        self.desconectar.set()
        log("Baja correcta: credenciales borradas. Ya no me puedo conectar a la Central")

    def opcion_estado(self):
        print(f"WS {self.id_ws} '{self.ubicacion}'")
        print(f"  Credenciales: {'sí (' + self.ruta_credenciales + ')' if self.credencial else 'no (opción 1 para darse de alta)'}")
        print(f"  Conexión con la Central: {'autenticada y cifrada' if self.canal else 'no conectada'}"
              f"{' (CLAVES REVOCADAS: opción 2)' if self.revocada else ''}")
        print(f"  Registry: {self.registry or 'no configurado'}")

    def menu(self):
        ayuda = ("Menú del Monitor:  1 = darse de alta en el Registry  |  2 = autenticarse con la Central\n"
                 "                   3 = darse de baja  |  4 = ver estado")
        print(ayuda, flush=True)
        while True:
            try:
                opcion = input().strip()
            except EOFError:
                log("Sin consola interactiva: menú desactivado")
                return
            if opcion == "1":
                self.opcion_alta()
            elif opcion == "2":
                if not self.credencial:
                    print("Primero hay que darse de alta (opción 1)")
                else:
                    self.reautenticar.set()
                    log("Autenticación manual solicitada")
            elif opcion == "3":
                self.opcion_baja()
            elif opcion == "4":
                self.opcion_estado()
            elif opcion:
                print(ayuda)

    def run(self):
        threading.Thread(target=self.hilo_central, daemon=True).start()
        threading.Thread(target=self.menu, daemon=True).start()
        log(f"WS {self.id_ws} ('{self.ubicacion}'). Registrándome en la Central "
            f"{self.ip_central}:{self.puerto_central}...")
        # El Engine recibe su ID de nosotros, así que esperamos a que la Central lo valide
        while not self.registrada.wait(timeout=1):
            pass

        servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        servidor.bind(("0.0.0.0", self.puerto_engine))
        servidor.listen(1)
        servidor.settimeout(1)  # para que Ctrl+C funcione en Windows
        try:
            while True:
                conn = self.esperar_engine(servidor)
                try:
                    self.vigilar_engine(conn)
                except (FinConversacion, ConnectionError, OSError) as e:
                    log(f"Conexión con el Engine perdida ({e}): lo trato como avería")
                    self.averia = True
                finally:
                    conn.close()
        finally:
            servidor.close()
            if self.central:
                try:
                    self.central.sendall(EOT)
                except OSError:
                    pass
                self.cerrar_central()


def main():
    parser = argparse.ArgumentParser(description="WM_WS_M")
    parser.add_argument("puerto_engine", type=int, help="Puerto donde escucho a mi Engine")
    parser.add_argument("ip_central", help="IP o nombre de la Central")
    parser.add_argument("puerto_central", type=int, help="Puerto de la Central")
    parser.add_argument("id_ws", help="Identificador de la Watering Station")
    parser.add_argument("ubicacion", nargs="?", default="Sin ubicacion")
    parser.add_argument("--registry", default=os.environ.get("WM_REGISTRY_URL"),
                        help="URL del Registry, p. ej. https://54.205.133.6:8443")
    parser.add_argument("--cert", default="registry.crt", help="Certificado del Registry (el único en el que confío)")
    parser.add_argument("--credenciales", default=".", help="Carpeta donde se guarda credenciales_<id>.json")
    args = parser.parse_args()
    try:
        Monitor(args.id_ws, args.ubicacion, args.ip_central, args.puerto_central,
                args.puerto_engine, args.registry, args.cert, args.credenciales).run()
    except KeyboardInterrupt:
        log("Apagando Monitor")


if __name__ == "__main__":
    main()
