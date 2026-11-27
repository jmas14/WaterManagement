import json
import requests

API_KEY = "PON_AQUI_TU_API_KEY"
URL = "https://api.openweathermap.org/data/2.5/weather"

while True:
    ciudad = input("\nCiudad (vacio para salir): ").strip()
    if not ciudad:
        break

    r = requests.get(URL, params={"q": ciudad, "appid": API_KEY,
                                  "units": "metric", "lang": "es"})
    print("Codigo HTTP:", r.status_code)

    datos = r.json()
    print(json.dumps(datos, indent=2, ensure_ascii=False))  # respuesta completa

    if r.status_code == 200:
        print("Temperatura:", datos["main"]["temp"], "C")
        print("Clima:", datos["weather"][0]["main"], "-", datos["weather"][0]["description"])