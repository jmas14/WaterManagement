"""
WM_W - Weather Control Office (Release 2).

Uso: python WM_W.py

De momento: consultar_clima(), leer_config(), motivo_alerta(), mostrar_clima_WS()
(vigila el clima cada 4 s) y la maqueta del menú (consola + panel web en el puerto
8083). Solo funciona la opción 1 del menú.
"""

import json
import threading
import time

import requests

URL_OPENWEATHER = "https://api.openweathermap.org/data/2.5/weather"
ARCHIVO_CONFIG = "wm_w_config.json"
# Valores de weather[0].main de OpenWeather que significan que llueve
LLUVIA = {"Rain", "Drizzle", "Thunderstorm"}
PERIODO = 4          # segundos entre consultas a OpenWeather (enunciado)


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


def motivo_alerta(temp, clima):
    """Decide si se puede regar con este clima.
    Devuelve "HELADA" o "LLUVIA" si hay que suspender el riego, o None si se puede regar."""
    if temp < 0:
        return "HELADA"
    if clima in LLUVIA:
        return "LLUVIA"
    return None


def mostrar_clima_WS():
    """Cada PERIODO segundos revisa el clima de todas las WS del archivo.
    Solo escribe por pantalla cuando cambia algo: empieza o termina una alerta, o hay un error."""
    ultimo = {}   # id_ws -> último resultado mostrado: "HELADA", "LLUVIA", "OK" o el texto del error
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
                nuevo, texto = str(e), f"{id_ws} ({ciudad}): {e}"
            else:
                motivo = motivo_alerta(temp, clima)
                nuevo = motivo or "OK"
                if motivo:
                    texto = f"ALERTA {motivo} en {id_ws} ({ciudad}, {temp} C, {clima})"
                else:
                    texto = f"{id_ws} ({ciudad}, {temp} C, {clima}): se puede regar"
            if ultimo.get(id_ws) != nuevo:
                log(texto)
                ultimo[id_ws] = nuevo

        # Olvidar las WS que se han quitado del archivo
        for id_ws in [w for w in ultimo if w not in config["estaciones"]]:
            del ultimo[id_ws]
        time.sleep(PERIODO)


def menu():
    """Menú de consola (maqueta): pide los datos, pero aún no hace nada con ellos."""
    while True:
        print("\n========== WM_W - Oficina meteorológica ==========")
        print(" 1) Ver el clima de las estaciones")
        print(" 2) Poner o cambiar la ciudad de una estación")
        print(" 3) Quitar una estación")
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
            print(f"Cambiar {id_ws} a {ciudad}: (pendiente de implementar)")
        elif op == "3":
            id_ws = input("ID de la estación: ").strip()
            print(f"Quitar {id_ws}: (pendiente de implementar)")
        elif op == "0":
            break
        else:
            print("Opción no válida.")


if __name__ == "__main__":
    import clima_web; clima_web.arrancar()
    # daemon=True: cuando el menú termina (opción 0), el hilo de mostrar_clima_WS termina con él
    threading.Thread(target=mostrar_clima_WS, daemon=True).start()
    try:
        menu()
    except (KeyboardInterrupt, EOFError):
        pass
    print("WM_W terminado.")