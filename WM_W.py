"""
WM_W - Weather Control Office (Release 2).

Uso: python WM_W.py

De momento: consultar_clima() y la maqueta del menú (consola + panel web en el
puerto 8083). Las opciones del menú todavía no hacen nada.
"""

import requests

URL_OPENWEATHER = "https://api.openweathermap.org/data/2.5/weather"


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
            print("(pendiente de implementar)")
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
    try:
        menu()
    except (KeyboardInterrupt, EOFError):
        pass
    print("WM_W terminado.")