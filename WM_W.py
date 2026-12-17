"""
WM_W - Weather Control Office (Release 2).

Uso: python WM_W.py

De momento: consultar_clima(), leer_config(), insertar_estacion(), motivo_alerta(),
avisar_api_central() (manda la alerta o su cancelación a la API_Central),
enviar_clima() (manda el último clima medido para que el Front lo muestre),
mostrar_clima_WS() (vigila el clima cada 4 s y avisa a la API_Central), sincronizar_registry() (trae las WS
nuevas del Registry cada 15 s) y el menú (consola + panel web en el puerto
8083).
"""

import json
import os
import threading
import time

import requests

from registry_cliente import ClienteRegistry

URL_OPENWEATHER = "https://api.openweathermap.org/data/2.5/weather"
ARCHIVO_CONFIG = "wm_w_config.json"
# Valores de weather[0].main de OpenWeather que significan que llueve
LLUVIA = {"Rain", "Drizzle", "Thunderstorm"}
PERIODO = 4          # segundos entre consultas a OpenWeather (enunciado)
PERIODO_REGISTRY = 15  # segundos entre consultas al Registry (las altas de WS son raras)


def log(msg):
    print(f"\n[{time.strftime('%H:%M:%S')}] [WM_W] {msg}", flush=True)


def consultar_clima(ciudad, api_key):
    """Pregunta a OpenWeather el clima actual de una ciudad.
    Devuelve (temperatura en C, clima). Si algo falla, lanza una excepción."""
    r = requests.get(URL_OPENWEATHER, timeout=3,
                     params={"q": ciudad, "appid": api_key,
                             "units": "metric", "lang": "es"})
    if r.status_code == 401:
        raise Exception("API key de OpenWeather no válida (401)")
    if r.status_code == 404:
        raise Exception(f"OpenWeather no conoce la ciudad '{ciudad}' (404)")
    r.raise_for_status()          # cualquier otro error HTTP (500, 429...)
    datos = r.json()
    return datos["main"]["temp"], datos["weather"][0]["main"]


def leer_config():
    """Lee wm_w_config.json y devuelve un diccionario con api_key, api_central y estaciones.
    Se lee entero cada vez que se llama: así se ven los cambios sin reiniciar WM_W.
    Si el archivo no existe o está mal escrito, lanza una excepción con un mensaje claro."""
    try:
        # utf-8-sig: acepta el archivo tanto si el Bloc de notas le pone BOM como si no
        with open(ARCHIVO_CONFIG, encoding="utf-8-sig") as f:
            config = json.load(f)
    except FileNotFoundError:
        raise Exception(f"No existe {ARCHIVO_CONFIG}. Cópialo de wm_w_config.ejemplo.json "
                        "y pon tu API key.")
    except json.JSONDecodeError as e:
        raise Exception(f"{ARCHIVO_CONFIG} está mal escrito (línea {e.lineno}): {e.msg}")
    for campo in ("api_key", "api_central", "estaciones"):
        if campo not in config:
            raise Exception(f"Falta el campo '{campo}' en {ARCHIVO_CONFIG}")
    return config


def insertar_estacion(id_ws, ciudad):
    """Asigna una ciudad a una WS en el archivo de configuración.
    Si la WS no está, la añade; si ya está, le cambia la ciudad.
    Devuelve la ciudad que tenía antes, o None si la WS es nueva."""
    config = leer_config()                      # el archivo tal como está ahora
    anterior = config["estaciones"].get(id_ws)  # None si la WS no estaba
    config["estaciones"][id_ws] = ciudad        # sirve igual para añadir y para cambiar
    # Se escribe en un archivo temporal y luego se renombra de golpe: así el hilo
    # mostrar_clima_WS nunca puede leer el archivo a medio escribir
    tmp = ARCHIVO_CONFIG + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(config, f, indent=2, ensure_ascii=False)
    os.replace(tmp, ARCHIVO_CONFIG)
    return anterior


def motivo_alerta(temp, clima):
    """Decide si se puede regar con este clima.
    Devuelve "HELADA" o "LLUVIA" si hay que suspender el riego, o None si se puede regar."""
    if temp < 0:
        return "HELADA"
    if clima in LLUVIA:
        return "LLUVIA"
    return None


def cabeceras_api():
    """Cabecera X-API-Key para las escrituras en la API_Central. La clave se lee de la variable de
    entorno WM_API_KEY (la misma con la que se arranca la API_Central) y nunca va en el archivo de
    configuración, para no subirla a GitHub por error. Sin variable, no se manda cabecera."""
    clave = os.environ.get("WM_API_KEY", "").strip()
    return {"X-API-Key": clave} if clave else {}


def enviar_clima(url_api, id_ws, ciudad, temp, clima):
    """Manda a la API_Central el último clima medido de una WS (PUT <url_api>/api/clima/<id_ws>),
    para que el Front lo muestre. Lanza una excepción si la API no lo acepta (no contesta 202)."""
    r = requests.put(f"{url_api.rstrip('/')}/api/clima/{id_ws}", timeout=3, headers=cabeceras_api(),
                     json={"ciudad": ciudad, "temp": temp, "clima": clima})
    if r.status_code != 202:
        raise Exception(f"API_Central contestó {r.status_code}: {r.text.strip()[:100]}")


def avisar_api_central(url_api, id_ws, motivo, ciudad=None, temp=None):
    """Avisa a la API_Central del clima de una WS.
    Si hay motivo ("HELADA" o "LLUVIA"), manda la alerta:     PUT    <url_api>/api/alertas/<id_ws>
    Si motivo es None (el clima es favorable), la cancela:     DELETE <url_api>/api/alertas/<id_ws>
    Si la API_Central no lo acepta (no contesta 202) o no responde, lanza una excepción."""
    url = f"{url_api.rstrip('/')}/api/alertas/{id_ws}"
    cabeceras = cabeceras_api()
    if motivo:
        r = requests.put(url, timeout=3, headers=cabeceras,
                         json={"motivo": motivo, "ciudad": ciudad, "temp": temp})
    else:
        r = requests.delete(url, timeout=3, headers=cabeceras)
    if r.status_code != 202:
        raise Exception(f"API_Central contestó {r.status_code}: {r.text.strip()[:100]}")


def mostrar_clima_WS():
    """Cada PERIODO segundos revisa el clima de todas las WS del archivo.
    Solo escribe por pantalla cuando cambia algo: empieza o termina una alerta, o hay un error.
    Cuando cambia la decisión de una WS (alerta o clima favorable), se lo avisa a la API_Central.
    Si el aviso falla, lo reintenta en la siguiente vuelta hasta que la API_Central lo acepta."""
    ultimo = {}   # id_ws -> último resultado mostrado: "HELADA", "LLUVIA", "OK" o el texto del error
    avisado = {}  # id_ws -> último aviso que la API_Central ha aceptado: "HELADA", "LLUVIA" o None
    error_api = None   # último error de la API_Central mostrado, para no repetirlo cada 4 s
    clima_enviado = {}  # id_ws -> hora (time.time()) del último clima que la API_Central aceptó
    while True:
        try:
            config = leer_config()          # se relee cada vez: cambios en caliente
        except Exception as e:
            if ultimo.get("config") != str(e):
                log(f"Error: {e}")
                ultimo["config"] = str(e)
            time.sleep(PERIODO)
            continue
        ultimo.pop("config", None)

        for id_ws, ciudad in config["estaciones"].items():
            try:
                temp, clima = consultar_clima(ciudad, config["api_key"])
            except Exception as e:
                # Sin datos del clima no se avisa de nada: no saber el clima no es buen tiempo
                nuevo, texto = str(e), f"{id_ws} ({ciudad}): {e}"
            else:
                motivo = motivo_alerta(temp, clima)
                nuevo = motivo or "OK"
                if motivo:
                    texto = f"ALERTA {motivo} en {id_ws} ({ciudad}, {temp} C, {clima})"
                else:
                    texto = f"{id_ws} ({ciudad}, {temp} C, {clima}): se puede regar"
                # El clima medido se manda cada 15 s para que el Front lo muestre. Si falla no se avisa aquí:
                # el aviso de alerta de abajo ya informa de que la API_Central no responde.
                if time.time() - clima_enviado.get(id_ws, 0) >= 15:
                    try:
                        enviar_clima(config["api_central"], id_ws, ciudad, temp, clima)
                        clima_enviado[id_ws] = time.time()
                    except Exception:
                        pass
                # Avisar si la API_Central aún no sabe esto. La primera vez (WS que no está en
                # avisado) se avisa siempre, también del buen tiempo: así, si WM_W se reinicia,
                # se cancela una alerta que se hubiera quedado puesta.
                if id_ws not in avisado or avisado[id_ws] != motivo:
                    try:
                        avisar_api_central(config["api_central"], id_ws, motivo, ciudad, temp)
                    except requests.exceptions.RequestException:
                        # No hay conexión (apagada, URL mal, AWS caído...): un solo mensaje para todas las WS
                        if error_api != "caida":
                            log(f"API_Central no responde en {config['api_central']}. Se reintentará cada {PERIODO} s")
                            error_api = "caida"
                    except Exception as e:
                        # Contestó, pero no aceptó el aviso (p. ej. 400 por un ID mal escrito)
                        if error_api != str(e):
                            log(f"API_Central no aceptó el aviso de {id_ws}: {e}. Se reintentará")
                            error_api = str(e)
                    else:
                        avisado[id_ws] = motivo
                        if error_api is not None:
                            log("API_Central: conexión recuperada")
                            error_api = None
            if ultimo.get(id_ws) != nuevo:
                log(texto)
                ultimo[id_ws] = nuevo

        # Olvidar las WS que se han quitado del archivo
        for id_ws in [w for w in ultimo if w not in config["estaciones"]]:
            del ultimo[id_ws]
        for id_ws in [w for w in avisado if w not in config["estaciones"]]:
            del avisado[id_ws]
        for id_ws in [w for w in clima_enviado if w not in config["estaciones"]]:
            del clima_enviado[id_ws]
        time.sleep(PERIODO)


def sincronizar_registry():
    """Cada PERIODO_REGISTRY segundos pide al Registry la lista de WS dadas de alta y añade
    al archivo de configuración las que falten, con la ciudad por defecto.
    No cambia la ciudad de las WS que ya están ni borra ninguna.
    Si el Registry no responde, lo avisa una sola vez y lo sigue intentando."""
    ultimo_error = None   # último error mostrado, para no repetirlo en cada vuelta
    while True:
        try:
            config = leer_config()
            for campo in ("registry", "registry_cert", "ciudad_por_defecto"):
                if campo not in config:
                    raise Exception(f"Falta el campo '{campo}' en {ARCHIVO_CONFIG}")
            cliente = ClienteRegistry(config["registry"], config["registry_cert"])
            registradas = cliente.listar()      # GET /api/ws: [{"id", "ubicacion", ...}, ...]
        except Exception as e:
            if str(e) != ultimo_error:
                log(f"Registry: {e}")
                ultimo_error = str(e)
            time.sleep(PERIODO_REGISTRY)
            continue
        if ultimo_error is not None:
            log("Registry: conexión recuperada")
            ultimo_error = None

        for ws in registradas:
            id_ws = ws["id"]
            if id_ws in config["estaciones"]:
                continue                        # ya estaba: se respeta su ciudad
            try:
                insertar_estacion(id_ws, config["ciudad_por_defecto"])
            except Exception as e:
                log(f"No se pudo añadir {id_ws}: {e}")
                continue
            log(f"{id_ws} añadida desde el Registry con la ciudad {config['ciudad_por_defecto']}"
                " (cámbiala con la opción 2)")
        time.sleep(PERIODO_REGISTRY)


def menu():
    """Menú de consola de WM_W."""
    while True:
        print("\n========== WM_W - Oficina meteorológica ==========")
        print(" 1) Ver el clima de las estaciones")
        print(" 2) Asignar ciudad a WS")
        print(" 0) Salir")
        op = input("Opción: ").strip()
        if op == "1":
            try:
                config = leer_config()
            except Exception as e:
                print("Error:", e)
                continue
            for id_ws, ciudad in config["estaciones"].items():
                try:
                    temp, clima = consultar_clima(ciudad, config["api_key"])
                    motivo = motivo_alerta(temp, clima)
                    decision = f"ALERTA {motivo}" if motivo else "se puede regar"
                    print(f"  {id_ws}: {ciudad} -> {temp} C, {clima} -> {decision}")
                except Exception as e:
                    print(f"  {id_ws}: {ciudad} -> Error: {e}")
        elif op == "2":
            id_ws = input("ID de la estación (p. ej. WS-01): ").strip()
            ciudad = input("Ciudad (p. ej. Alicante o Moscow,RU): ").strip()
            if not id_ws or not ciudad:
                print("Hay que escribir el ID y la ciudad.")
                continue
            try:
                anterior = insertar_estacion(id_ws, ciudad)
            except Exception as e:
                print("Error:", e)
                continue
            if anterior is None:
                print(f"{id_ws} añadida con la ciudad {ciudad}.")
            else:
                print(f"{id_ws}: ciudad cambiada de {anterior} a {ciudad}.")
        elif op == "0":
            break
        else:
            print("Opción no válida.")


if __name__ == "__main__":
    import clima_web; clima_web.arrancar()
    # daemon=True: cuando el menú termina (opción 0), el hilo de mostrar_clima_WS termina con él
    threading.Thread(target=mostrar_clima_WS, daemon=True).start()
    # En otro hilo: si el Registry (AWS) tarda o cae, la vigilancia del clima no se entera
    threading.Thread(target=sincronizar_registry, daemon=True).start()
    try:
        menu()
    except (KeyboardInterrupt, EOFError):
        pass
    print("WM_W terminado.")