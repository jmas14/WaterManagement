# Guía de prueba en local — WaterManagement

Todo corre en Docker: no hace falta tener Python ni Kafka instalados.
Cada componente se abre en **su propia terminal (CMD)**, situada en la carpeta del proyecto.

## 1. Arrancar Kafka y la Central

```
docker compose down
docker compose up -d --build
docker attach central
```

En esta terminal queda el panel de la Central. Comandos que acepta:

| Comando | Qué hace |
|---|---|
| `r WS-01 10` | Iniciar un riego de 10 s (sin número = sin límite). `r * 10` = todas |
| `b WS-01` | Bloquear (Fuera de Servicio). Para el riego si lo hay. `b *` = todas |
| `a WS-01` | Activar de nuevo. `a *` = todas |
| `f WS-01` | Simular una fuga desde la Central (como la tecla K del Engine): el Monitor la detecta y la WS pasa a FUGA. `f *` = todas |
| `s WS-01` | Resolver la fuga simulada (como la tecla O del Engine). `s *` = todas |
| `x WS-01` | Revocar las claves de una WS (Release 2): queda Fuera de Servicio hasta que su Monitor se reautentique |
| `o FO-07` | Dar de alta un operador |
| `l` | Listar operadores |
| `p` | Mostrar el panel |

Para salir de la Central **sin pararla**: `Ctrl+P` y después `Ctrl+Q`.
Para volver: `docker attach central`.

Operadores dados de alta de serie: `FO-01` a `FO-05`.

## 2. Estación WS-01 (dos terminales)

A partir de la Release 2 una estación **tiene que darse de alta en el Registry** antes de conectarse.
El Registry arranca con el resto (`docker compose up -d`) y crea su certificado en `certs/registry.crt`.

Monitor (los parámetros `--registry` y `--cert` le dicen dónde está el Registry y en qué certificado confiar):
```
docker compose run --rm --name ws1-m monitor 6001 central 5000 WS-01 "Parque Central" --registry https://registry:8443 --cert certs/registry.crt
```
La primera vez el Monitor avisa de que no tiene credenciales. En su terminal, escribe **`1`** (+ Enter)
para darse de alta: guarda la credencial en `credenciales_WS-01.json` (no se sube a GitHub) y se conecta solo.
Menú del Monitor: `1` alta · `2` autenticarse con la Central · `3` baja · `4` estado.
Engine:
```
docker compose run --rm engine kafka:29092 ws1-m:6001
```

Teclas del Engine (+ Enter): `K` simular fuga · `O` resolver fuga · `R 10` riego manual de 10 s
(`R` solo = sin límite) · `F` finalizar el riego · `E` ver estado · `S` salir.

## 3. Estación WS-02 (dos terminales más)

```
docker compose run --rm --name ws2-m monitor 6001 central 5000 WS-02 "Jardin Norte" --registry https://registry:8443 --cert certs/registry.crt
```
(y `1` + Enter para darse de alta, como con WS-01)
```
docker compose run --rm engine kafka:29092 ws2-m:6001
```

## 4. Operadores

Interactivo:
```
docker compose run --rm operador kafka:29092 FO-01
```
Comandos: `WS-01 10` (riego de 10 s; `0` = sin límite; sin número = 10 s) · `lista` · `salir`.

Desde fichero (espera 4 s entre servicios):
```
docker compose run --rm operador kafka:29092 FO-02 --fichero servicios.txt
```

## 5. Pruebas que cubren el enunciado

| # | Prueba | Resultado esperado |
|---|---|---|
| 1 | Arrancar Monitor sin Engine | WS en FUGA (el Monitor no recibe respuesta del Engine) |
| 2 | Arrancar el Engine | WS pasa a DISPONIBLE |
| 3 | FO-01: `WS-01 10` | Mensajes paso a paso, AUTORIZADO, caudal y volumen cada segundo, resumen final |
| 4 | FO con `--fichero servicios.txt` | 4 servicios con 4 s entre ellos; WS-99 DENEGADO |
| 5 | Operador no registrado (`FO-99`) | DENEGADO: OPERADOR_NO_REGISTRADO |
| 6 | Riego largo y `K` en el Engine | Riego cortado al momento, FO recibe INTERRUMPIDO (FUGA), Central en FUGA |
| 7 | Pedir riego en WS con fuga, luego `O` | DENEGADO: WS_FUGA; tras `O`, DISPONIBLE |
| 8 | Central `b WS-02` con riego en curso | Riego cortado (BLOQUEO), WS en FUERA_SERVICIO, peticiones denegadas |
| 9 | Central `a WS-02` | DISPONIBLE de nuevo |
| 10 | Central `r WS-01 5` | Riega como si lo pidiera un operador |
| 11 | Engine `R` y luego `F` | Riego manual validado por la Central; termina con FINALIZADO_EN_WS |
| 12 | Dos FO piden la misma WS a la vez | Una lo consigue, la otra DENEGADO: WS_OCUPADA |
| 13 | Cerrar la terminal de un Engine | WS en FUGA; al relanzarlo, DISPONIBLE |
| 14 | Cerrar un Monitor durante un riego | Riego cortado (DESCONEXION), WS DESCONECTADA; al relanzarlo vuelve |
| 15 | `docker restart central` durante un riego | Monitores se reconectan solos, el panel sale de la BD y el riego sigue |
| 16 | `docker restart kafka` | Todos los módulos se reconectan solos |
| 17 | Monitor sin credenciales | No se conecta; avisa de que hay que darse de alta (opción `1`) |
| 18 | Opción `1` del Monitor | Alta en el Registry, credencial en `credenciales_<id>.json`, la WS aparece en la Central |
| 19 | Monitor con un ID que no está en el Registry (credencial inventada) | La Central lo rechaza: NO_REGISTRADA, y no crea la estación |
| 20 | Central `x WS-01` | WS-01 FUERA_SERVICIO, el Monitor NO reconecta solo y avisa; el Engine se queda sin clave (cierra la válvula si regaba) |
| 21 | Opción `2` del Monitor tras la revocación | Se reautentica con una clave nueva y la WS vuelve a DISPONIBLE |
| 22 | Opción `3` del Monitor (baja) | Credenciales borradas; la Central corta la conexión y no deja volver |
| 23 | Ver el tráfico (p. ej. con Wireshark en el puerto 5000) | Solo el reto-respuesta va en claro; el resto no se lee |

Todo el bloque 17–23 está automatizado en `python prueba_autenticacion.py` (68 comprobaciones, sin Docker ni Kafka).

## 6. Ver la base de datos

```
docker exec central python -c "import sqlite3; c=sqlite3.connect('/app/wm.db'); [print(r) for r in c.execute('select * from estaciones')]"
```
Tablas: `estaciones`, `operadores`, `riegos`, `eventos`, y de la Release 2 `registro_ws` (credenciales
cifradas), `claves_ws` (versión y revocación de claves) y `auditoria` (quién, desde qué IP, qué acción).

Auditoría (también se escribe en `wm.db.auditoria.jsonl`):
```
docker exec central python -c "import sqlite3; c=sqlite3.connect('/app/wm.db'); [print(r) for r in c.execute('select ts,origen,ip,accion,resultado,detalle from auditoria order by id desc limit 20')]"
```

## 7. Apagar todo

```
docker compose down
```
Para empezar con la BD vacía, borrar `wm.db*` **y** los `credenciales_*.json` (las altas viven en esa BD, así que
las credenciales antiguas dejarían de valer).
