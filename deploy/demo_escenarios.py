#!/usr/bin/env python3
"""
Demostración automática de WaterManagement Release 2 (PC 1 del laboratorio).

Simula la actividad de un sistema de riego real usando SOLO los componentes ya desplegados con
deploy/lab.sh, sin modificarlos ni reiniciarlos:

  - Los operarios reales FO-01, FO-02 y FO-03 (contenedores wm_fo01..wm_fo03) piden riegos escribiendo
    en su propio menú la orden existente  r <WS> <segundos>.
  - La oficina meteorológica real WM_W (contenedor wm_wm_w) simula helada, lluvia y clima favorable con
    sus órdenes existentes  f <WS>, r <WS>, ok <WS>  y, al terminar, vuelve a la ciudad real de cada WS
    con  c <WS> <ciudad>  (quita la simulación manual).
  - WM_Central decide como siempre (autoriza o deniega); el script solo OBSERVA su estado mediante
    peticiones de lectura a API_Central (GET /api/stations y GET /api/audit).

Cómo se escribe en los menús: igual que './deploy/lab.sh attach <componente>' (docker attach
--sig-proxy=false), pero desde una pseudo-terminal propia: se escribe la línea, se sale con Ctrl-P Ctrl-Q
(el componente sigue en marcha) y se comprueba en 'docker logs' que el componente confirmó la orden.
Nunca se envía Ctrl-C ni fin de fichero a ningún componente.

Uso (desde la raíz del repositorio, en el PC 1, con WM_W y los FO arrancados):
  python3 deploy/demo_escenarios.py                 Demostración completa (unos 4-5 minutos)
  python3 deploy/demo_escenarios.py --dry-run       Solo comprobaciones y plan (no envía ninguna orden)
  python3 deploy/demo_escenarios.py --ws WS-01,WS-02,WS-03 --fo FO-01,FO-02,FO-03
  python3 deploy/demo_escenarios.py --restaurar     Quita las simulaciones de clima que dejó una ejecución
                                                    anterior interrumpida a la fuerza (p. ej. kill -9)
Detener: Ctrl-C (una vez). El script deja de enviar órdenes y quita las simulaciones de clima que él mismo
activó (c <WS> <ciudad>). Los riegos ya autorizados terminan solos, con normalidad.
"""

import argparse
import json
import os
import pty
import re
import select
import signal
import subprocess
import sys
import threading
import time
import tty
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STATE_FILE = os.path.join(os.getenv("XDG_RUNTIME_DIR") or "/tmp", f"wm_demo_escenarios_{os.getuid()}.json")
ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")

AVAILABLE, WATERING, OUT_OF_SERVICE = "DISPONIBLE", "REGANDO", "FUERA DE SERVICIO"

C_RESET, C_BOLD = "\033[0m", "\033[1m"


def _color(rgb: tuple, ansi: int) -> str:
    """Color claro y en negrita, legible sobre el fondo morado de Ubuntu y sobre fondos oscuros. Con una
    terminal de 24 bits (COLORTERM=truecolor, p. ej. la de Ubuntu) se usa un tono RGB claro fijo, que no
    depende de la paleta; en otra terminal, el color brillante estándar (90-97)."""
    if os.getenv("COLORTERM", "").lower() in ("truecolor", "24bit"):
        return "\033[1;38;2;{};{};{}m".format(*rgb)
    return f"\033[1;{ansi}m"


C_NORMAL = _color((255, 255, 255), 97)   # blanco brillante: mensajes normales e información general
C_INFO = _color((95, 245, 255), 96)      # cian brillante: cambios de estado y mensajes informativos
C_OK = _color((95, 255, 135), 92)        # verde brillante: riegos autorizados, finalizaciones, recuperaciones
C_WARN = _color((255, 228, 94), 93)      # amarillo brillante: avisos
C_WEATHER = C_WARN                       # amarillo brillante: alertas meteorológicas
C_BAD = _color((255, 112, 112), 91)      # rojo brillante: errores, rechazos, fuera de servicio
C_STEP = _color((255, 128, 255), 95)     # magenta brillante: títulos de las escenas


class DemoError(Exception):
    """Situación que impide continuar la demostración con seguridad."""


def now() -> str:
    return time.strftime("%H:%M:%S")


def out(msg: str, color: str = ""):
    print(f"{color}[{now()}] {msg}{C_RESET if color else ''}", flush=True)


# ==============================================================================
# CONFIGURACIÓN (la misma que usa deploy/lab.sh, solo lectura)
# ==============================================================================
def load_lab_conf() -> dict:
    script = ('cd "$1" || exit 1; . deploy/lab.conf >/dev/null || exit 1; '
              '[ -f deploy/lab.local.conf ] && . deploy/lab.local.conf >/dev/null; '
              'printf "%s\\n" "$CENTRAL_HOST" "$API_PORT" "${FRONT_PORT:-3000}" '
              '"${WM_W_CITIES_FILE:-ciudades_despliegue.json}"')
    res = subprocess.run(["bash", "-c", script, "_", ROOT], capture_output=True, text=True)
    lines = res.stdout.splitlines()
    if res.returncode != 0 or len(lines) < 4 or not lines[0]:
        raise DemoError("no se pudo leer deploy/lab.conf")
    return {"central_host": lines[0], "api_port": lines[1], "front_port": lines[2], "cities_file": lines[3]}


def container_of(component: str) -> str:
    """Mismo nombre que deploy/lab.sh: fo01 -> wm_fo01, wm-w -> wm_wm_w."""
    return f"{os.getenv('WM_LAB_PREFIX', 'wm')}_{component.replace('-', '_')}"


# ==============================================================================
# DOCKER: ESTADO, LOGS Y ESCRITURA EN EL MENÚ DE UN COMPONENTE
# ==============================================================================
def docker(*args, timeout=15) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)


def container_info(name: str) -> str:
    """'running true true' = en marcha, con terminal y con entrada estándar abierta ('' si no existe)."""
    try:
        res = docker("inspect", "-f", "{{.State.Status}} {{.Config.Tty}} {{.Config.OpenStdin}}", name)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return res.stdout.strip() if res.returncode == 0 else ""


def logs_since(name: str, since: float) -> str:
    try:
        res = docker("logs", "--since", f"{since:.3f}", name, timeout=20)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return ANSI_RE.sub("", (res.stdout or "") + (res.stderr or ""))


_menu_locks = {}
_menu_locks_guard = threading.Lock()


def _menu_lock(name: str) -> threading.Lock:
    with _menu_locks_guard:
        return _menu_locks.setdefault(name, threading.Lock())


def _type_into_menu(name: str, line: str):
    """Escribe UNA línea en el menú del contenedor, como una persona con 'lab.sh attach', y se desconecta
    con Ctrl-P Ctrl-Q. docker attach corre en su propia pseudo-terminal y sesión: un Ctrl-C en la terminal
    de la demostración no le llega, y --sig-proxy=false impide reenviar señales al contenedor."""
    pid, fd = pty.fork()
    if pid == 0:  # proceso hijo: su terminal es la pseudo-terminal
        try:
            tty.setraw(0)  # modo crudo: Ctrl-Q no lo consume el control de flujo de la terminal
        except Exception:
            pass
        try:
            os.execvp("docker", ["docker", "attach", "--sig-proxy=false",
                                 "--detach-keys=ctrl-p,ctrl-q", name])
        finally:
            os._exit(127)

    stop = threading.Event()

    def drain():  # se descarta lo que muestra el menú (para que la salida del componente nunca se bloquee)
        while not stop.is_set():
            try:
                ready, _, _ = select.select([fd], [], [], 0.2)
                if ready and not os.read(fd, 65536):
                    return
            except OSError:
                return

    reader = threading.Thread(target=drain, daemon=True)
    reader.start()
    exited = False
    try:
        time.sleep(1.5)                       # docker attach establece la conexión
        os.write(fd, (line + "\r").encode())  # la línea y Enter
        time.sleep(0.8)
        os.write(fd, b"\x10\x11")             # Ctrl-P Ctrl-Q: desconectarse SIN detener el componente
        deadline = time.time() + 6
        while time.time() < deadline:
            if os.waitpid(pid, os.WNOHANG)[0] == pid:
                exited = True
                break
            time.sleep(0.1)
    except OSError:
        pass
    finally:
        if not exited:
            # Solo se termina el cliente 'docker attach' de este script; el contenedor sigue en marcha
            for sig in (signal.SIGTERM, signal.SIGKILL):
                try:
                    os.kill(pid, sig)
                except ProcessLookupError:
                    break
                for _ in range(20):
                    try:
                        if os.waitpid(pid, os.WNOHANG)[0] == pid:
                            exited = True
                            break
                    except ChildProcessError:
                        exited = True
                        break
                    time.sleep(0.1)
                if exited:
                    break
        stop.set()
        reader.join(timeout=1)
        try:
            os.close(fd)
        except OSError:
            pass


def menu_command(name: str, line: str, confirm_re: str, timeout: float = 6.0) -> bool:
    """Envía la orden y espera a ver en el log del componente su confirmación (texto propio del módulo)."""
    with _menu_lock(name):
        since = time.time() - 0.5
        if container_info(name).split()[:1] != ["running"]:
            raise DemoError(f"el contenedor {name} no está en marcha")
        _type_into_menu(name, line)
        pattern = re.compile(confirm_re)
        deadline = time.time() + timeout
        while time.time() < deadline:
            if pattern.search(logs_since(name, since)):
                return True
            time.sleep(0.5)
        return False


# ==============================================================================
# API_CENTRAL: OBSERVACIÓN DEL SISTEMA (SOLO LECTURA)
# ==============================================================================
def api_get(base: str, path: str, timeout: float = 4.0):
    with urllib.request.urlopen(f"{base}{path}", timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


class Observer:
    """Consulta API_Central cada segundo y muestra los cambios de estado de las estaciones y las auditorías
    relevantes (solicitudes autorizadas/denegadas, alertas climáticas)."""

    AUDIT_ACTIONS = ("WATERING_REQUEST", "WEATHER_ALERT", "WEATHER_NORMAL", "WATERING_TIMEOUT")

    def __init__(self, base: str, stations: list):
        self.base = base
        self.stations = stations
        self.lock = threading.Lock()
        self.snapshot = {}
        self.audits = []
        self._seen = set()
        self.running = False
        self.api_ok = True

    @staticmethod
    def _audit_key(a: dict):
        return (a.get("timestamp"), a.get("entity"), a.get("action"), a.get("description"))

    def refresh(self, announce: bool = True):
        try:
            stations = api_get(self.base, "/api/stations")
            audits = api_get(self.base, "/api/audit")
        except Exception:
            if self.api_ok and announce:
                out("AVISO: API_Central no responde; se sigue intentando...", C_WARN)
            self.api_ok = False
            return
        if not self.api_ok and announce:
            out("API_Central vuelve a responder.", C_INFO)
        self.api_ok = True
        new_snap = {s["id"]: s for s in stations if isinstance(s, dict) and "id" in s}
        with self.lock:
            old = self.snapshot
            self.snapshot = new_snap
            fresh = []
            for a in audits if isinstance(audits, list) else []:
                key = self._audit_key(a)
                if key not in self._seen:
                    self._seen.add(key)
                    fresh.append(dict(a, _arrived=time.time()))
            self.audits.extend(fresh)
        if not announce:
            return
        for ws in self.stations:
            before, after = old.get(ws), new_snap.get(ws)
            if not before or not after:
                continue
            if before.get("status") != after.get("status"):
                extra = f" (operario {after.get('operator')})" if after.get("status") == WATERING else ""
                if before.get("status") == WATERING:
                    extra = f" — riego de {before.get('operator')} terminado ({after.get('vol', 0) or 0:.2f} L)"
                color = (C_BAD if after.get("status") == OUT_OF_SERVICE else
                         C_OK if after.get("status") == AVAILABLE else C_INFO)
                out(f"   {ws}: {before.get('status')} -> {C_BOLD}{after.get('status')}{C_RESET}{color}{extra}", color)
            if bool(before.get("weather_alert")) != bool(after.get("weather_alert")):
                if after.get("weather_alert"):
                    out(f"   {ws}: Central registra ALERTA CLIMÁTICA ({after['weather_alert'].get('reason')})", C_WEATHER)
                else:
                    out(f"   {ws}: Central cancela la alerta climática", C_OK)
            if before.get("available_for_watering") != after.get("available_for_watering"):
                out(f"   {ws}: {'ADMITE' if after.get('available_for_watering') else 'NO admite'} nuevos riegos", C_INFO)
        for a in fresh:
            if a.get("action") in self.AUDIT_ACTIONS and (
                    a.get("entity") in self.stations or any(ws in str(a.get("description")) for ws in self.stations)):
                desc = str(a.get("description"))
                color = (C_BAD if "DENEGADA" in desc or a.get("action") == "WATERING_TIMEOUT" else
                         C_OK if "AUTORIZADA" in desc or a.get("action") == "WEATHER_NORMAL" else
                         C_WEATHER if a.get("action") == "WEATHER_ALERT" else C_INFO)
                out(f"   Central (auditoría): {a.get('description')}", color)

    def start(self):
        self.refresh(announce=False)
        self.running = True

        def loop():
            while self.running:
                time.sleep(1.0)
                self.refresh()

        threading.Thread(target=loop, daemon=True).start()

    def station(self, ws: str) -> dict:
        with self.lock:
            return dict(self.snapshot.get(ws) or {})

    def wait_for(self, ws: str, pred, timeout: float) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if pred(self.station(ws)):
                return True
            time.sleep(0.5)
        return pred(self.station(ws))

    def wait_audit(self, since: float, pred, timeout: float):
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self.lock:
                for a in self.audits:
                    if a["_arrived"] >= since and pred(a):
                        return a
            time.sleep(0.5)
        return None


def idle_available(s: dict) -> bool:
    return (s.get("status") == AVAILABLE and bool(s.get("available_for_watering"))
            and not s.get("pending_start") and not s.get("weather_alert"))


# ==============================================================================
# DEMOSTRACIÓN
# ==============================================================================
class Demo:
    def __init__(self, args, conf):
        self.args = args
        self.conf = conf
        self.api = args.api or f"http://{conf['central_host']}:{conf['api_port']}"
        self.wmw = container_of("wm-w")
        self.fos = [f.strip().upper() for f in args.fo.split(",") if f.strip()]
        self.ws = []
        self.cities = {}
        self.touched = []  # WS cuyo clima ha simulado este script (se restauran al terminar)
        self.observer = None
        self.pause = args.pausa
        self.stopping = threading.Event()  # Ctrl-C: no se envían más órdenes

    # ---------------------------------------------------------------- utilidades
    def fo_container(self, fo: str) -> str:
        return container_of(fo.lower().replace("-", ""))

    def step(self, title: str):
        print(flush=True)
        out(f"=== {title} ===", C_STEP)

    def sleep(self, seconds: float, why: str = ""):
        if why:
            out(f"(pausa de {seconds:.0f} s: {why})", C_INFO)
        time.sleep(seconds)

    def save_state(self):
        data = {"wm_w": self.wmw, "cities": {ws: self.cities[ws] for ws in self.touched}}
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(tmp, STATE_FILE)

    # ---------------------------------------------------------------- comprobaciones
    def preflight(self):
        self.step("1. Comprobación de los componentes")
        if subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
            raise DemoError("Docker no responde en este equipo (¿PC 1? ¿permisos de docker?)")
        needed = [("WM_W", self.wmw)] + [(fo, self.fo_container(fo)) for fo in self.fos]
        for label, name in needed:
            info = container_info(name).split()
            if not info:
                raise DemoError(f"{label}: no existe el contenedor {name}. Arránquelo con ./deploy/lab.sh pc1 up --fo 3")
            if info[0] != "running":
                raise DemoError(f"{label}: el contenedor {name} está '{info[0]}'. Arránquelo con ./deploy/lab.sh pc1 start")
            if info[1:] != ["true", "true"]:
                raise DemoError(f"{label}: el contenedor {name} no tiene menú interactivo (no se creó con deploy/lab.sh)")
            out(f"{label}: contenedor {name} en marcha", C_OK)

        try:
            stations = api_get(self.api, "/api/stations")
            operators = {o.get("id") for o in api_get(self.api, "/api/operators")}
            status = api_get(self.api, "/api/status")
        except Exception as exc:
            raise DemoError(f"API_Central no responde en {self.api} ({exc.__class__.__name__})")
        out(f"API_Central responde en {self.api}", C_OK)
        missing = [fo for fo in self.fos if fo not in operators]
        if missing:
            raise DemoError(f"Central no tiene registrados los operarios {', '.join(missing)}")
        out(f"Operarios registrados en Central: {', '.join(self.fos)}", C_OK)
        feed = (status.get("weather_feed") or {}).get("status")
        if feed != "OK":
            raise DemoError(f"Central no está recibiendo el clima de WM_W (estado: {feed})")
        out("Central recibe el clima de WM_W", C_OK)

        path = os.path.join(ROOT, "WM_W", self.conf["cities_file"])
        try:
            with open(path, "r", encoding="utf-8") as f:
                cities = json.load(f)
        except (OSError, ValueError):
            raise DemoError(f"no se puede leer WM_W/{self.conf['cities_file']} (ciudades de WM_W)")
        cities = {str(k).strip().upper(): str(v).strip() for k, v in cities.items()}

        by_id = {s["id"]: s for s in stations}
        wanted = [w.strip().upper() for w in self.args.ws.split(",")] if self.args.ws else sorted(by_id)
        usable, reasons = [], []
        for ws in wanted:
            s = by_id.get(ws)
            why = ("no existe en Central" if not s else
                   "sin ciudad en WM_W" if ws not in cities else
                   "Monitor no conectado" if not s.get("monitor_connected") else
                   "Engine no operativo" if not s.get("engine_ok") else
                   "con alerta climática real" if s.get("weather_alert") else
                   "incidencia de cifrado" if s.get("channel_error") else
                   f"estado {s.get('status')}" if not idle_available(s) else "")
            (reasons.append(f"{ws}: {why}") if why else usable.append(ws))
        for r in reasons:
            if self.args.ws:
                out(f"{r}", C_BAD)
        limit = 3
        self.ws = usable[:limit]
        if len(self.ws) < 2 or (self.args.ws and len(usable) < len(wanted)):
            raise DemoError("se necesitan al menos 2 estaciones DISPONIBLES, sin alertas y conectadas "
                            f"(utilizables: {', '.join(usable) or 'ninguna'})")
        self.cities = {ws: cities[ws] for ws in self.ws}
        for ws in self.ws:
            out(f"{ws}: DISPONIBLE, Monitor y Engine conectados, ciudad real en WM_W: {self.cities[ws]}", C_OK)

    def check_no_previous_simulation(self):
        """Pregunta a WM_W ('s') si alguna WS elegida para el clima ya tiene una simulación manual previa:
        no se usa, porque al terminar el script solo debe deshacer lo que él mismo haya hecho."""
        since = time.time() - 0.5
        if not menu_command(self.wmw, "s", r"ESTADO DEL CLIMA EN TIEMPO REAL"):
            raise DemoError("WM_W no respondió a la orden 's' de su menú")
        time.sleep(0.5)
        text = logs_since(self.wmw, since)
        simulated = {ws for ws in self.ws if re.search(rf"•\s*{ws}\b.*SIMULACIÓN MANUAL", text)}
        if simulated:
            keep = [ws for ws in self.ws if ws not in simulated]
            out(f"WM_W ya tiene una simulación manual previa en {', '.join(sorted(simulated))}: "
                f"no se usará (el script no deshace cambios ajenos).", C_WARN)
            self.ws = keep + sorted(simulated)  # las simuladas solo se usan para riegos, nunca para el clima
            if len(keep) < 2:
                raise DemoError("se necesitan 2 estaciones sin simulación manual previa en WM_W "
                                "(quítela con 'c <WS> <ciudad>' en WM_W o elija otras con --ws)")
        out("WM_W: ninguna estación elegida tiene simulación manual previa", C_OK)

    # ---------------------------------------------------------------- acciones
    def fo(self, i: int) -> str:
        return self.fos[i % len(self.fos)]

    def request(self, fo: str, ws: str, secs: int, expect_deny: bool = False, wait_start: bool = True) -> bool:
        """El operario escribe 'r <WS> <seg>' en su menú. Sin expect_deny solo se pide si la WS lo admite."""
        if self.stopping.is_set():
            return False
        if not expect_deny and not idle_available(self.observer.station(ws)):
            st = self.observer.station(ws)
            out(f"{fo} -> {ws}: se omite (la estación no admite riegos ahora: {st.get('status')})", C_INFO)
            return False
        kind = "solicitud que DEBE SER RECHAZADA" if expect_deny else "solicitud de riego"
        out(f"{C_BOLD}{fo}{C_RESET}{C_NORMAL} pide riego en {C_BOLD}{ws}{C_RESET}{C_NORMAL} durante {secs} s ({kind})", C_NORMAL)
        since = time.time()
        if not menu_command(self.fo_container(fo), f"r {ws} {secs}",
                            rf"Enviando solicitud de riego para {re.escape(ws)} \({secs} s\)"):
            raise DemoError(f"{fo} no confirmó la orden 'r {ws} {secs}' en su menú")
        audit = self.observer.wait_audit(
            since - 1, lambda a: a.get("action") == "WATERING_REQUEST" and a.get("entity") == fo
            and ws in str(a.get("description")), timeout=15)
        if audit is None:
            raise DemoError(f"Central no registró la solicitud de {fo} para {ws} (¿Kafka?)")
        denied = "DENEGADA" in str(audit.get("description"))
        if expect_deny:
            if denied:
                out(f"RECHAZADA como se esperaba: {audit.get('details')}", C_BAD)
            else:
                out(f"AVISO: Central la autorizó (se esperaba un rechazo)", C_WARN)
            return denied
        if denied:
            out(f"Central DENEGÓ la solicitud: {audit.get('details')}", C_BAD)
            return False
        if wait_start and not self.observer.wait_for(
                ws, lambda s: s.get("status") == WATERING and s.get("operator") == fo, timeout=15):
            out(f"AVISO: {ws} no llegó a empezar a regar (el Engine no confirmó)", C_WARN)
            return False
        return True

    def wait_finished(self, stations: list, margin: float = 30.0, longest: int = 30):
        if not stations:
            return
        out(f"Esperando a que terminen los riegos de {', '.join(stations)}...", C_INFO)
        for ws in stations:
            if not self.observer.wait_for(ws, lambda s: s.get("status") != WATERING and not s.get("pending_start"),
                                          timeout=longest + margin):
                raise DemoError(f"el riego de {ws} no terminó en el tiempo previsto")

    def weather(self, ws: str, cmd: str):
        texts = {"f": ("HELADA", rf"Helada activada para {re.escape(ws)}"),
                 "r": ("LLUVIA", rf"Lluvia activada para {re.escape(ws)}"),
                 "ok": ("CLIMA FAVORABLE", rf"Clima favorable restaurado para {re.escape(ws)}")}
        label, confirm = texts[cmd]
        if ws not in self.touched:
            self.touched.append(ws)
            self.save_state()  # antes de cambiar nada: si el script muere, --restaurar sabe qué deshacer
        out(f"WM_W simula {label} en {ws}  (orden '{cmd} {ws}' en el menú de WM_W)", C_WEATHER)
        if not menu_command(self.wmw, f"{cmd} {ws}", confirm):
            raise DemoError(f"WM_W no confirmó la orden '{cmd} {ws}'")

    # ---------------------------------------------------------------- escenario
    def run(self):
        A, B = self.ws[0], self.ws[1]
        C = self.ws[2] if len(self.ws) > 2 else None
        f1, f2, f3 = self.fo(0), self.fo(1), self.fo(2)

        # 2. Riegos simultáneos de varios operarios
        self.step(f"2. Riegos SIMULTÁNEOS: {f1}->{A} 20 s, {f2}->{B} 15 s" + (f", {f3}->{C} 10 s" if C else ""))
        jobs = [(f1, A, 20), (f2, B, 15)] + ([(f3, C, 10)] if C else [])
        started = self.parallel(jobs)
        self.wait_finished(started, longest=20)
        self.sleep(self.pause, "observe en el Front cómo vuelven a DISPONIBLE")

        # 3. Riegos escalonados (secuenciales)
        self.step("3. Riegos ESCALONADOS de distintos operarios")
        started = []
        if self.request(f3, A, 10):
            started.append(A)
        self.sleep(5)
        if self.request(f1, B, 15):
            started.append(B)
        if C:
            self.sleep(5)
            if self.request(f2, C, 20):
                started.append(C)
        self.wait_finished(started, longest=20)
        self.sleep(self.pause, "fin de los riegos escalonados")

        # 4. Helada durante un riego
        self.step(f"4. HELADA durante un riego en {A} (el riego termina con normalidad y después queda fuera de servicio)")
        parallel = [(f1, A, 30)] + ([(f3, C, 20)] if C else [])
        started = self.parallel(parallel)
        if A not in started:
            raise DemoError(f"no se pudo iniciar el riego de {A} para la escena de helada")
        self.sleep(8, f"{A} lleva unos segundos regando")
        self.weather(A, "f")
        if not self.observer.wait_for(A, lambda s: bool(s.get("weather_alert")), timeout=15):
            raise DemoError(f"Central no registró la helada de {A}")
        out(f"{A} sigue REGANDO: el riego en curso termina con normalidad", C_INFO)
        if not self.observer.wait_for(A, lambda s: s.get("status") == OUT_OF_SERVICE, timeout=30 + 30):
            raise DemoError(f"{A} no pasó a FUERA DE SERVICIO tras el riego")
        out(f"{A} ha terminado su riego y está FUERA DE SERVICIO por la helada", C_BAD)
        self.sleep(4)
        self.request(f2, A, 10, expect_deny=True)
        self.sleep(self.pause, f"{A} sigue fuera de servicio")
        self.weather(A, "ok")
        if not self.observer.wait_for(A, idle_available, timeout=20):
            raise DemoError(f"{A} no recuperó la disponibilidad tras el clima favorable")
        out(f"{A} recupera la disponibilidad (DISPONIBLE)", C_OK)
        self.wait_finished([ws for ws in started if ws != A], longest=20)
        self.sleep(self.pause, "fin de la escena de helada")

        # 5. Lluvia en otra estación
        self.step(f"5. LLUVIA en {B}")
        if not self.observer.wait_for(B, idle_available, timeout=20):
            raise DemoError(f"{B} no está disponible para la escena de lluvia")
        started = []
        if C and self.request(f2, C, 20):
            started.append(C)
        self.weather(B, "r")
        if not self.observer.wait_for(B, lambda s: s.get("status") == OUT_OF_SERVICE, timeout=15):
            raise DemoError(f"{B} no pasó a FUERA DE SERVICIO por la lluvia")
        out(f"{B} FUERA DE SERVICIO por lluvia" + (f"; {C} sigue regando con normalidad" if C in started else ""),
            C_BAD)
        self.sleep(4)
        self.request(f3, B, 15, expect_deny=True)
        self.sleep(self.pause, f"{B} sigue fuera de servicio")
        self.weather(B, "ok")
        if not self.observer.wait_for(B, idle_available, timeout=20):
            raise DemoError(f"{B} no recuperó la disponibilidad tras eliminar la lluvia")
        out(f"{B} recupera la disponibilidad (DISPONIBLE)", C_OK)
        self.sleep(3)
        if self.request(f3, B, 10):
            started.append(B)
        self.wait_finished(started, longest=20)

    def parallel(self, jobs: list) -> list:
        """Varias solicitudes a la vez (operarios distintos). Devuelve las WS que empezaron a regar."""
        results, errors = {}, []

        def worker(fo, ws, secs):
            try:
                results[ws] = self.request(fo, ws, secs)
            except DemoError as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=job) for job in jobs]
        for t in threads:
            t.start()
        for t in threads:
            while t.is_alive():  # join con espera corta: Ctrl-C sigue funcionando
                t.join(0.2)
        if errors:
            raise errors[0]
        return [ws for ws, ok in results.items() if ok]

    # ---------------------------------------------------------------- restauración
    def restore_weather(self) -> bool:
        """Quita SOLO las simulaciones que activó este script: 'c <WS> <ciudad real>' en WM_W."""
        ok_all = True
        for ws in list(self.touched):
            city = self.cities.get(ws)
            out(f"Restaurando el clima real de {ws}: orden 'c {ws} {city}' en WM_W (quita la simulación)", C_WEATHER)
            try:
                done = menu_command(self.wmw, f"c {ws} {city}", rf"Ubicación de {re.escape(ws)} actualizada")
            except DemoError as exc:
                done = False
                out(f"ERROR: {exc}", C_BAD)
            if done:
                self.touched.remove(ws)
                if self.touched:
                    self.save_state()
            else:
                ok_all = False
                out(f"ERROR: WM_W no confirmó la restauración de {ws}", C_BAD)
        if ok_all:
            try:
                os.remove(STATE_FILE)
            except FileNotFoundError:
                pass
        return ok_all

    def report_final_weather(self, stations: list):
        if not stations or self.observer is None:
            return
        time.sleep(6)  # un ciclo de WM_W (4 s) con el clima real
        for ws in stations:
            s = self.observer.station(ws)
            info = s.get("weather_info") or {}
            if s.get("weather_alert"):
                out(f"{ws}: sin simulación. El clima REAL de {info.get('city')} tiene alerta "
                    f"({s['weather_alert'].get('reason')}): no la ha creado este script.", C_WARN)
            else:
                out(f"{ws}: sin simulación; clima real de {info.get('city', self.cities.get(ws))}, estado {s.get('status')}", C_OK)


# ==============================================================================
# ENTRADA PRINCIPAL
# ==============================================================================
def restore_from_state_file() -> int:
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except FileNotFoundError:
        out("No hay simulaciones pendientes de una ejecución anterior.", C_OK)
        return 0
    except (OSError, ValueError):
        out(f"No se puede leer {STATE_FILE}", C_BAD)
        return 1

    class _Args:
        api = "-"; fo = ""; ws = ""; pausa = 0
    demo = Demo(_Args(), {"central_host": "", "api_port": "", "front_port": "", "cities_file": ""})
    demo.wmw = data.get("wm_w") or demo.wmw
    demo.cities = dict(data.get("cities") or {})
    demo.touched = list(demo.cities)
    return 0 if demo.restore_weather() else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Demostración automática de WaterManagement (PC 1).")
    parser.add_argument("--fo", default="FO-01,FO-02,FO-03", help="Operarios a usar (por defecto FO-01,FO-02,FO-03)")
    parser.add_argument("--ws", default="", help="Estaciones a usar, 2 o 3 (por defecto las 3 primeras disponibles)")
    parser.add_argument("--pausa", type=float, default=6.0, help="Pausa entre escenas en segundos (por defecto 6)")
    parser.add_argument("--api", default="", help="URL de API_Central (por defecto la de deploy/lab.conf)")
    parser.add_argument("--dry-run", action="store_true", help="Solo comprobaciones y plan; no envía órdenes")
    parser.add_argument("--si", action="store_true", help="No pedir confirmación antes de empezar")
    parser.add_argument("--restaurar", action="store_true",
                        help="Quitar las simulaciones de clima de una ejecución anterior interrumpida")
    args = parser.parse_args()

    if args.restaurar:
        return restore_from_state_file()
    if os.path.exists(STATE_FILE):
        out(f"Una ejecución anterior dejó simulaciones de clima sin quitar ({STATE_FILE}).", C_BAD)
        out("Ejecute primero:  python3 deploy/demo_escenarios.py --restaurar", C_BAD)
        return 1
    if len([f for f in args.fo.split(",") if f.strip()]) < 2:
        out("Se necesitan al menos 2 operarios (--fo)", C_BAD)
        return 1

    demo = None
    interrupted = failed = False
    original_handlers = {}

    def on_signal(signum, frame):
        raise KeyboardInterrupt

    for sig in (signal.SIGTERM, signal.SIGHUP):
        original_handlers[sig] = signal.signal(sig, on_signal)

    try:
        conf = load_lab_conf()
        demo = Demo(args, conf)
        demo.preflight()
        f1, f2, f3 = demo.fo(0), demo.fo(1), demo.fo(2)
        A, B = demo.ws[0], demo.ws[1]
        C = demo.ws[2] if len(demo.ws) > 2 else None
        print(f"\n{C_STEP}Plan (duración aproximada: 4-5 minutos):{C_RESET}{C_NORMAL}")
        print(f"  2. Simultáneos: {f1}->{A} 20 s, {f2}->{B} 15 s" + (f", {f3}->{C} 10 s" if C else ""))
        print(f"  3. Escalonados (cada 5 s): {f3}->{A} 10 s, {f1}->{B} 15 s" + (f", {f2}->{C} 20 s" if C else ""))
        print(f"  4. {f1}->{A} 30 s" + (f" y {f3}->{C} 20 s" if C else "") +
              f"; a los 8 s HELADA en {A} (f): termina el riego y queda FUERA DE SERVICIO;"
              f"\n     {f2}->{A} 10 s es RECHAZADA; clima favorable (ok) y {A} vuelve a DISPONIBLE")
        print(f"  5. " + (f"{f2}->{C} 20 s; " if C else "") + f"LLUVIA en {B} (r): FUERA DE SERVICIO; {f3}->{B} 15 s "
              f"es RECHAZADA;\n     clima favorable (ok), {B} vuelve a DISPONIBLE y {f3}->{B} 10 s se autoriza")
        print(f"  6. Limpieza: 'c {A} {demo.cities[A]}' y 'c {B} {demo.cities[B]}' en WM_W (vuelven al clima real)")
        print(f"  Front: http://{conf['central_host']}:{conf['front_port']}   |   Detener: Ctrl-C (restaura el clima)\n{C_RESET}", end="")
        print()
        if args.dry_run:
            out("--dry-run: no se ha enviado ninguna orden.", C_OK)
            return 0
        if not args.si and sys.stdin.isatty():
            input("Pulse Enter para empezar (Ctrl-C para cancelar)... ")

        demo.observer = Observer(demo.api, demo.ws)
        demo.observer.start()
        demo.check_no_previous_simulation()
        demo.run()
        demo.step("6. Fin de la demostración: se quitan las simulaciones de clima")
    except KeyboardInterrupt:
        interrupted = True
        if demo is not None:
            demo.stopping.set()
        print(flush=True)
        out("Interrupción recibida: no se envían más órdenes.", C_WARN)
    except DemoError as exc:
        out(f"ERROR: {exc}. Se detiene la demostración.", C_BAD)
        failed = True
        if demo is not None:
            demo.stopping.set()

    # Restauración (sin dejar que otro Ctrl-C la corte a medias)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    for sig, handler in original_handlers.items():
        signal.signal(sig, signal.SIG_IGN)
    ok = True
    if demo is not None and demo.touched:
        restored = list(demo.touched)
        ok = demo.restore_weather()
        demo.report_final_weather([ws for ws in restored if ws not in demo.touched])
        if not ok:
            out("Quedan simulaciones sin quitar. Ejecute: python3 deploy/demo_escenarios.py --restaurar", C_BAD)
    if demo is not None and demo.observer is not None:
        demo.observer.running = False
    if interrupted or failed:
        out("Demostración detenida. Los riegos ya autorizados terminan solos con normalidad.", C_INFO)
        return 1 if (failed or not ok) else 130
    out("Demostración completada. Sistema en estado normal, sin simulaciones de clima del script.", C_OK)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
