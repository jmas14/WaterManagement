"""Kafka falso en memoria para pruebas locales (un único proceso, sin broker)."""
import threading, time
TOPIC_SOLICITUDES = "wm.solicitudes"; TOPIC_RESPUESTAS = "wm.respuestas"; TOPIC_ORDENES = "wm.ordenes"
TOPIC_TELEMETRIA = "wm.telemetria"; TOPIC_ESTADO_RED = "wm.estado_red"
TODOS_LOS_TOPICS = [TOPIC_SOLICITUDES, TOPIC_RESPUESTAS, TOPIC_ORDENES, TOPIC_TELEMETRIA, TOPIC_ESTADO_RED]
_bus = {t: [] for t in TODOS_LOS_TOPICS}
_grupos = {}
_lock = threading.Lock()

def asegurar_topics(broker): pass
class _P:
    def send(self, topic, key=None, value=None):
        with _lock: _bus[topic].append((key, value))
    def flush(self, timeout=None): pass
def crear_productor(broker): return _P()
class _C:
    def __init__(self, topics, grupo):
        self.topics, self.grupo = topics, grupo
        with _lock:
            self.pos = {t: _grupos.get((grupo, t), len(_bus[t])) if grupo else len(_bus[t]) for t in topics}
    def assignment(self): return True
    def poll(self, timeout_ms=0): time.sleep(timeout_ms / 1000)
    def __iter__(self):
        while True:
            hay = False
            for t in self.topics:
                with _lock:
                    if self.pos[t] < len(_bus[t]):
                        k, v = _bus[t][self.pos[t]]; self.pos[t] += 1
                        if self.grupo: _grupos[(self.grupo, t)] = self.pos[t]
                        hay = True
                    else: continue
                yield type("R", (), {"key": k, "value": v})()
            if not hay: time.sleep(0.05)
def crear_consumidor(broker, *topics, grupo=None): return _C(topics, grupo)
def ip_local(): return "127.0.0.1"
def enviar(productor, topic, mensaje, clave=None):
    productor.send(topic, key=clave, value=dict(mensaje, ts=time.time(), ip=ip_local())); return True
def mensajes(consumidor):
    for r in consumidor:
        if isinstance(r.value, dict) and "tipo" in r.value: yield r.key, r.value
