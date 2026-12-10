"""
clima_web.py - Panel web de la oficina meteorológica (WM_W).

Se engancha a WM_W.py con UNA línea en main():
        import clima_web; clima_web.arrancar()

De momento SOLO es la maqueta: muestra datos de ejemplo y los botones responden
"pendiente de implementar". Cuando WM_W tenga su lógica, estado() y accion()
leerán y cambiarán los datos reales.

Rutas (servidor de web_comun.py):
  GET  /             -> la página del panel
  GET  /api/estado   -> JSON con las WS, su ciudad y su clima (la página lo pide cada segundo)
  POST /api/accion   -> las mismas opciones que el menú de consola:
                        {"accion": "ciudad", "id_ws": "WS-01", "ciudad": "Alicante"}
                        {"accion": "quitar", "id_ws": "WS-01"}

Puerto: variable de entorno WEB_PORT (8083 por defecto).
"""

import os
import re
import time

import web_comun

PUERTO_POR_DEFECTO = 8083
RE_ID = re.compile(r"^[A-Za-z0-9_-]{1,20}$")

# Datos de ejemplo para ver cómo queda el panel (se quitarán con la lógica real)
_EJEMPLO = [
    {"id_ws": "WS-01", "ciudad": "Alicante", "temp": 17.4, "clima": "Clear", "alerta": None},
    {"id_ws": "WS-02", "ciudad": "Yakutsk,RU", "temp": -21.6, "clima": "Snow", "alerta": "HELADA"},
    {"id_ws": "WS-03", "ciudad": "Santiago de Compostela", "temp": 11.2, "clima": "Rain", "alerta": "LLUVIA"},
]
_mensajes = []


def _hora():
    return time.strftime("%H:%M:%S")


def _mensaje(texto):
    _mensajes.insert(0, {"hora": _hora(), "texto": texto})
    del _mensajes[30:]


def estado():
    return {"demo": True, "openweather": None, "api_central": None,
            "estaciones": _EJEMPLO, "eventos": list(_mensajes), "hora": _hora()}


def accion(datos):
    id_ws = str(datos.get("id_ws", "")).strip()
    if not RE_ID.match(id_ws):
        return 400, {"error": "ID de WS no válido (letras, números, - y _)."}
    if datos.get("accion") == "ciudad":
        ciudad = str(datos.get("ciudad", "")).strip()
        if not ciudad:
            return 400, {"error": "Escribe una ciudad."}
        _mensaje(f"[web] Cambiar {id_ws} a {ciudad}: pendiente de implementar.")
    elif datos.get("accion") == "quitar":
        _mensaje(f"[web] Quitar {id_ws}: pendiente de implementar.")
    else:
        return 400, {"error": "Acción desconocida."}
    return 501, {"error": "Pendiente de implementar."}


def arrancar(puerto=None):
    """Lanza el panel web de WM_W en un hilo aparte."""
    puerto = puerto or int(os.environ.get("WEB_PORT", PUERTO_POR_DEFECTO))
    pagina = _PLANTILLA.replace("/*ESTILO*/", web_comun.ESTILO + web_comun.ESTILO_EXTRA)
    return web_comun.servir(puerto, pagina, estado, {"/api/accion": accion}, nombre="WM_W")


_PLANTILLA = r"""<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>WaterManagement - Oficina meteorol&oacute;gica</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Nunito:wght@400;600;700;800&display=swap" rel="stylesheet">
<style>
/*ESTILO*/
.rejilla { display: grid; grid-template-columns: repeat(auto-fill, minmax(230px, 1fr)); gap: 16px; }
.fila-botones { display: flex; flex-wrap: wrap; gap: 12px; align-items: center; }
.demo { margin: 0 0 24px; padding: 12px 16px; border-radius: 12px; border: 1px dashed var(--borde-fuerte);
        background: var(--vidrio); color: var(--suave); font-weight: 600; }
</style>
</head>
<body>
<header class="barra">
  <div class="barra-in">
    <div class="marca">
      <span class="logo" aria-hidden="true">
        <svg width="20" height="20" viewBox="0 0 24 24" fill="currentColor"><path d="M6.5 19a4.5 4.5 0 0 1-.4-9A6 6 0 0 1 17.7 8.6 5.2 5.2 0 0 1 17.5 19z"/></svg>
      </span>
      <div><strong>WaterManagement</strong><span class="sub">Oficina meteorol&oacute;gica (WM_W)</span></div>
    </div>
    <div class="indicadores">
      <span class="pildora" id="p-ow" data-ok="unknown"><i class="punto"></i><span>OpenWeather</span></span>
      <span class="pildora" id="p-api" data-ok="unknown"><i class="punto"></i><span>API_Central</span></span>
      <time class="hora" id="hora"></time>
    </div>
  </div>
</header>

<main class="pagina">
  <div id="aviso" role="alert">Sin conexi&oacute;n con WM_W. Reintentando...</div>
  <p class="demo" id="demo" hidden>Maqueta: los datos son de ejemplo y los botones a&uacute;n no hacen nada.</p>

  <section class="kpis" aria-label="Resumen">
    <div class="kpi"><p class="kpi-n" id="k-ws">0</p><p class="kpi-t">Estaciones vigiladas</p></div>
    <div class="kpi"><p class="kpi-n" id="k-alertas">0</p><p class="kpi-t">Alertas activas</p></div>
    <div class="kpi"><p class="kpi-n">4<small> s</small></p><p class="kpi-t">Consulta a OpenWeather</p></div>
  </section>

  <section class="panel" aria-labelledby="t-ws">
    <div class="panel-cab"><h2 id="t-ws">Clima en cada estaci&oacute;n</h2></div>
    <div class="rejilla" id="rejilla"><p class="vacio">No hay estaciones.</p></div>
  </section>

  <section class="panel" aria-labelledby="t-cfg">
    <div class="panel-cab"><h2 id="t-cfg">Ciudades de las estaciones</h2></div>
    <form id="form" novalidate style="max-width: 380px;">
      <div class="campo">
        <label for="ws">ID de la estaci&oacute;n</label>
        <input id="ws" type="text" maxlength="20" autocomplete="off" placeholder="WS-01">
      </div>
      <div class="campo">
        <label for="ciudad">Ciudad</label>
        <input id="ciudad" type="text" maxlength="60" autocomplete="off" placeholder="Alicante o Moscow,RU">
        <p class="ayuda">El cambio se aplica en la siguiente consulta, sin reiniciar nada.</p>
      </div>
      <div class="fila-botones">
        <button class="btn" type="submit">Guardar ciudad</button>
        <button class="btn peligro" id="b-quitar" type="button">Quitar estaci&oacute;n</button>
      </div>
    </form>
    <p class="retro" id="retro" role="status"></p>
  </section>

  <section class="panel" aria-labelledby="t-ev">
    <div class="panel-cab"><h2 id="t-ev">Mensajes de WM_W</h2></div>
    <ul class="lineas" id="lineas"><li class="vacia">Aqu&iacute; saldr&aacute;n las alertas y avisos a la Central.</li></ul>
  </section>
</main>

<script>
const $ = id => document.getElementById(id);
function el(tag, clase, texto) {
  const e = document.createElement(tag);
  if (clase) e.className = clase;
  if (texto !== undefined) e.textContent = texto;
  return e;
}
function pildora(id, ok) { $(id).dataset.ok = ok === null ? "unknown" : String(ok); }

function tarjeta(w) {
  const t = el("article", "tarjeta");
  t.dataset.estado = w.alerta ? "FUERA_SERVICIO" : "DISPONIBLE";
  t.append(el("h3", "id", w.id_ws), el("p", "ubi", w.ciudad));
  const m = el("div", "medidas");
  const c = el("p", "caudal");
  c.append(el("b", "", w.temp === null ? "--" : w.temp.toFixed(1)), el("span", "", "°C"));
  m.append(c, el("p", "detalle", w.clima || "Sin datos"));
  t.append(m, el("p", "estado", w.alerta ? "Alerta: " + w.alerta : "Se puede regar"));
  return t;
}

function pintar(d) {
  $("hora").textContent = d.hora;
  $("demo").hidden = !d.demo;
  pildora("p-ow", d.openweather);
  pildora("p-api", d.api_central);
  $("k-ws").textContent = d.estaciones.length;
  $("k-alertas").textContent = d.estaciones.filter(w => w.alerta).length;
  const r = $("rejilla");
  r.replaceChildren(...(d.estaciones.length ? d.estaciones.map(tarjeta) : [el("p", "vacio", "No hay estaciones.")]));
  const ul = $("lineas");
  ul.replaceChildren();
  if (!d.eventos.length) { ul.append(el("li", "vacia", "Aquí saldrán las alertas y avisos a la Central.")); return; }
  for (const e of d.eventos) {
    const li = el("li");
    li.append(el("time", "", e.hora), document.createTextNode(e.texto));
    ul.append(li);
  }
}

function retro(texto, error) { $("retro").className = error ? "retro error" : "retro"; $("retro").textContent = texto; }

async function accion(cuerpo) {
  retro("");
  try {
    const r = await fetch("/api/accion", {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(cuerpo)});
    const j = await r.json();
    if (!r.ok) retro(j.error || "No se pudo hacer.", true); else retro("Hecho.");
  } catch (e) { retro("Sin conexión con WM_W.", true); }
  actualizar();
}

function idValido() {
  const id = $("ws").value.trim();
  if (!/^[A-Za-z0-9_-]{1,20}$/.test(id)) { retro("Escribe el ID de la estación (por ejemplo WS-01).", true); return null; }
  return id;
}
$("form").addEventListener("submit", ev => {
  ev.preventDefault();
  const id = idValido(); if (!id) return;
  const ciudad = $("ciudad").value.trim();
  if (!ciudad) { retro("Escribe una ciudad.", true); return; }
  accion({accion: "ciudad", id_ws: id, ciudad});
});
$("b-quitar").addEventListener("click", () => { const id = idValido(); if (id) accion({accion: "quitar", id_ws: id}); });

async function actualizar() {
  try {
    const r = await fetch("/api/estado", {cache: "no-store"});
    if (!r.ok) throw new Error(r.status);
    pintar(await r.json());
    $("aviso").style.display = "none";
  } catch (e) {
    $("aviso").style.display = "block";
  }
}
actualizar();
setInterval(actualizar, 1000);
</script>
</body>
</html>
"""