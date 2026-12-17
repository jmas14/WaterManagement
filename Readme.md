# WaterManagement

Práctica no guiada de **Sistemas Distribuidos** (Universidad de Alicante, curso 2026/27).

WaterManagement es un sistema distribuido que controla una red de estaciones de riego (WS) desde una Central.
Usa sockets TCP para registrar cada estación y vigilar su salud, Kafka para las solicitudes de riego y la
telemetría, y SQLite para guardar el estado. Todo se ejecuta en contenedores Docker.

Autores: ver [Nombres.txt](Nombres.txt).

## Módulos

| Módulo | Fichero | Qué hace |
|---|---|---|
| Central | `WM_Central.py` | Autentica estaciones y operarios, autoriza riegos, bloquea y activa estaciones, revoca claves, audita y guarda el estado en SQLite |
| Monitor (WM_WS_M) | `WM_WS_M.py` | Se da de alta en el Registry, se autentica con la Central, comprueba la salud del Engine y avisa de fugas |
| Engine (WM_WS_E) | `WM_WS_E.py` | Simula la electroválvula y el caudalímetro y ejecuta los riegos |
| Operario (WM_FO) | `WM_FO.py` | Pide y detiene riegos, uno a uno o desde un fichero (`servicios.txt`) |
| Registry | `WM_Registry.py` | API REST por HTTPS donde las estaciones se dan de alta y de baja |
| Clima | `WM_W.py`, `clima_web.py` | Weather Control Office: consulta OpenWeather y avisa a la API_Central de heladas y lluvia |
| API_Central | `API_Central.py` | API REST: recibe las alertas de clima de WM_W y ofrece el estado de la red al Front |
| Front | `front.py`, `front/index.html` | Página web (HTML + JS) que consulta la API_Central cada segundo |
| Utilidades | `kafka_comun.py`, `protocol.py`, `seguridad.py`, `registry_cliente.py` | Kafka compartido, tramas `<STX>datos<ETX><LRC>`, seguridad y cliente del Registry |
| Paneles web | `central_web.py`, `operario_web.py`, `engine_web.py`, `web_comun.py` | Interfaz web de cada módulo |

## Puertos

| Puerto | Qué es |
|---|---|
| 5000 | Sockets de la Central (Monitores) |
| 9092 | Kafka |
| 8080 | Panel web de la Central |
| 8081 | Panel web del Operario |
| 8082 | Panel web del Engine |
| 8083 | Panel del servicio de clima |
| 8090 | API_Central (REST) |
| 8091 | Front (web pública) |
| 8443 | Registry (HTTPS) |

## Cómo se ejecuta

Con Docker. Todos los módulos usan la misma imagen, `arrozconpolloxd/watermanagement`
(se construye y se publica con GitHub Actions en cada push a `main`).

**En local:** `docker compose up -d --build` levanta Kafka, la Central y el Registry. Las estaciones y los
operarios se lanzan cada uno en su terminal; los pasos exactos están en [GUIA_PRUEBA_LOCAL.md](GUIA_PRUEBA_LOCAL.md).

**En AWS:** `docker-compose.aws.yml` levanta Kafka, la Central y el Registry en el servidor. Los Monitores,
Engines y Operarios se ejecutan en los PCs del laboratorio apuntando a la IP pública del router.

```bash
docker compose -f docker-compose.aws.yml pull
docker compose -f docker-compose.aws.yml up -d
```

La base de datos (`wm.db`) no se borra al reiniciar la Central: contiene las altas del Registry.
Para empezar de cero: `docker compose -f docker-compose.aws.yml down` y borrar el volumen `central_data`.

## API_Central y Front (Release 2)

La API_Central es un proceso aparte que comparte `wm.db` con la Central. **Escribe** los avisos de clima en la tabla
`avisos_clima` (la Central los aplica cada segundo, en orden) y **lee** el estado de la red para el Front.

| Método y ruta | Quién | Para qué |
|---|---|---|
| `GET /api/estado` | Front | Todo junto: estaciones, operarios, eventos y alertas |
| `GET /api/ws`, `/api/ws/{id}`, `/api/operarios`, `/api/riegos`, `/api/eventos`, `/api/alertas` | cualquiera | Lectura (sin credenciales) |
| `PUT /api/alertas/{id}` | WM_W | Alerta de clima `{"motivo": "HELADA"\|"LLUVIA", "ciudad": "...", "temp": -4.8}` |
| `DELETE /api/alertas/{id}` | WM_W | El clima vuelve a ser favorable |
| `PUT /api/clima/{id}` | WM_W | Último clima medido `{"ciudad": "Alicante", "temp": 14.2, "clima": "Clouds"}`. WM_W lo manda cada 15 s, la API lo guarda en memoria (caduca a los 120 s sin renovarse) y `GET /api/estado` y `GET /api/clima` lo devuelven. El Front lo muestra en la tarjeta de cada estación |

Las escrituras (`PUT` y `DELETE`) piden la cabecera `X-API-Key`. WM_W la lee de la variable de entorno `WM_API_KEY` (la misma con la que se arranca la API_Central), por ejemplo `WM_API_KEY=<clave> python WM_W.py`. La clave no se guarda en `wm_w_config.json`.

Las escrituras exigen la cabecera `X-API-Key` si la API se arranca con la variable `WM_API_KEY` (en AWS va en un
fichero `.env` junto al compose; ver `.env.ejemplo`). El cuerpo está limitado a 64 KB, los accesos con clave incorrecta
y los avisos quedan en la auditoría, y la API abre la base de datos en modo solo lectura para consultar.
Si llega una alerta de clima durante un riego, no se corta: el riego termina con normalidad y entonces la WS pasa a fuera de servicio.

## Seguridad (Release 2)

**Registry.** API REST por HTTPS (TLS 1.2 o superior) con certificado autofirmado; el cliente solo confía en el
`registry.crt` que se le da (*certificate pinning*). El alta devuelve una credencial de 256 bits que solo se
muestra una vez y que se guarda **cifrada** (AES-256-GCM, clave maestra en `WM_MASTER_KEY` o en `master.key`).

| Método y ruta | Para qué |
|---|---|
| `POST /api/ws` | Alta (`{"id": "WS-01", "ubicacion": "Parque Central"}`): 201 con la credencial, o 409 si ya existe |
| `GET /api/ws`, `GET /api/ws/{id}` | Consultar, sin credenciales |
| `PUT /api/ws/{id}` | Cambiar la ubicación (exige la credencial) |
| `DELETE /api/ws/{id}` | Baja (exige la credencial) |

**Autenticación Monitor–Central.** Solo entran las WS dadas de alta en el Registry. Se autentican por
reto-respuesta (HMAC-SHA256): la credencial nunca viaja por la red, y el Monitor comprueba también que la Central
conoce la credencial (autenticación mutua). Cada WS tiene su propia clave, derivada de su credencial (HKDF).

**Cifrado.** Después de autenticarse, todo lo que intercambian el Monitor y la Central va cifrado con AES-256-GCM
y con un número de secuencia (un mensaje repetido o manipulado se rechaza y se audita). Los mensajes de Kafka entre
el Engine y la Central van cifrados con la misma clave; lo que llega sin cifrar se descarta.

**Fuga desde la Central.** En la Central, `f WS-01` simula una fuga y `s WS-01` la resuelve: la Central manda al Engine una
orden cifrada (como las teclas K y O de su consola), el Monitor detecta el KO y avisa, y la WS pasa a FUGA o vuelve a DISPONIBLE.
En el panel web de la Central (puerto 8080), los botones **Simular fuga** y **Arreglar fuga** hacen lo mismo para la estación elegida o para todas.

**Revocación.** En la Central, `x WS-01` revoca las claves: la WS queda fuera de servicio, su Monitor no reconecta
solo y tiene que usar la opción 2 de su menú (*autenticarse*) para recibir una clave nueva. Si una WS conectada se da
de baja en el Registry, la Central le corta la conexión.

**Auditoría.** Cada evento relevante queda en la tabla `auditoria` de `wm.db` y en `wm.db.auditoria.jsonl`, con
fecha y hora, quién, desde qué IP, acción, resultado y detalle (autenticaciones, riegos, paradas, bloqueos,
fugas, revocaciones, altas y bajas en el Registry). Nunca se guardan credenciales.

**Menú del Monitor:** `1` alta en el Registry · `2` autenticarse · `3` baja · `4` estado.

```bash
python registry_cliente.py https://54.205.133.6:8443 --cert registry.crt alta WS-01 "Parque Central"
python WM_WS_M.py 6001 54.205.133.6 5000 WS-01 "Parque Central" --registry https://54.205.133.6:8443 --cert registry.crt
```

Lo que **no** se sube a GitHub (está en `.gitignore`): `master.key`, `*.key`, `credenciales_*.json`, `wm.db*`,
`*.jsonl` y cualquier clave de API.

**Limitaciones conocidas:** el Monitor entrega la clave a su Engine por un socket local sin cifrar (se asume la
misma máquina); en Kafka la protección contra mensajes repetidos se pierde si se reinicia la Central; revocar
claves rota la clave pero la credencial raíz sigue siendo válida hasta que se da de baja la WS; la IP de los
operarios en la auditoría la declara el propio emisor.

## Pruebas

```bash
pip install -r requirements.txt
python prueba_registry.py .          # Registry: altas, credenciales, TLS, auditoría (33 comprobaciones)
python prueba_seguridad.py           # claves, HMAC, canal cifrado, replay y manipulación
python prueba_autenticacion.py       # extremo a extremo: Registry + Central + Monitor + Engine (68 comprobaciones)
python prueba_api_central.py         # API_Central: lectura, alertas con clave, límites y auditoría
```

`prueba_autenticacion.py` usa un Kafka simulado (`stubs/kafka_comun.py`), así que no necesita Docker. Incluye un
proxy que captura el tráfico para comprobar qué vería un espía en la red, ataques (sin autenticar, credencial falsa,
paquete repetido o manipulado, Central falsa, mensajes falsos en Kafka), revocación de claves y baja en el Registry.

## Estado de la Release 2

| Parte | Estado |
|---|---|
| WM_Registry (HTTPS, altas y bajas) | Hecho |
| Autenticación Monitor–Central | Hecho |
| Cifrado Central–WS (sockets y Kafka) | Hecho |
| Revocación de claves y auditoría | Hecho |
| API_Central (alertas y lectura) y Front web | Hecho |
| WM_W (OpenWeather) | En desarrollo |
