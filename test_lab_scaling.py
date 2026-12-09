#!/usr/bin/env python3
"""
Pruebas del despliegue escalable del laboratorio (deploy/lab.sh): de 1 a 20 operarios FO y estaciones WS.

Parte 1 (siempre; sin Docker):
  1. --dry-run para 1, 2, 7 y 20 instancias en PC 1 y PC 2: IDs FO-NN/WS-NN, contenedores, puertos
     únicos (WS_PORT_BASE + NN), ubicaciones y ciudades; --dry-run no ejecuta nada ni guarda estado.
  2. Rechazo de cantidades no válidas (0, 21, texto), de --fo en PC 2 y de opciones desconocidas.
  3. deploy/estaciones.conf: WS-01..WS-20 únicas, con ubicación y ciudad, repartidas entre 3 ciudades
     distintas (límite gratuito de OpenWeather con WM_W cada 4 s) y compatibilidad con WS-01/WS-02.
  4. gen-cities (ciudades de WM_W): genera WS-01..WS-N, conserva los cambios hechos en ejecución, --reset,
     retira las WS por encima de N, no reescribe si no cambia y avisa si se supera el límite.
  5. WM_Central da de alta FO-01..FO-20 sin tocar los operarios existentes ni sus nombres.
  6. Front: posiciones de WS-01..WS-20 en el mapa, y WS-17..WS-20 sin solaparse con otras.
  7. docker_run.sh: imagen configurable (WM_IMAGE) y OPENWEATHER_URL opcional para WM_W.

Parte 2 (opcional; WM_LAB_DOCKER_TEST=1 y Docker disponible): entorno Docker AISLADO
  Kafka, Registry y Central de prueba en puertos propios, OpenWeather simulado, imagen 'wm_lab_test' y
  contenedores con prefijo 'wmlab' (no toca los contenedores, imágenes ni datos del usuario). Ejecuta el
  lab.sh real sobre una copia del árbol de trabajo y comprueba: despliegues de 1, 7 y 20, ampliación sin
  reinicios ni duplicados, autenticación de WS-01..WS-20, enlace Monitor-Engine, meteorología y alertas
  para todas las estaciones, riegos completos de FO-01..FO-20 sobre WS-01..WS-20 (simultáneos),
  persistencia de credenciales y consumo de CPU/RAM.
"""

import json
import math
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

ROOT = os.path.dirname(os.path.abspath(__file__))
LAB = os.path.join(ROOT, "deploy", "lab.sh")
CHECK = os.path.join(ROOT, "deploy", "lab_check.py")
STATIONS = os.path.join(ROOT, "deploy", "estaciones.conf")
for p in (ROOT, os.path.join(ROOT, "WM_Central")):
    if p not in sys.path:
        sys.path.insert(0, p)


def run_lab(*args, cwd=ROOT, env_extra=None, timeout=120):
    """Ejecuta el lab.sh del árbol 'cwd' (en la integración, el de la copia aislada: nunca el del repositorio)."""
    env = dict(os.environ)
    env.update(env_extra or {})
    script = os.path.join(cwd, "deploy", "lab.sh")
    return subprocess.run(["bash", script, *args], cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout)


def plan_rows(output):
    """Filas de la tabla del plan (--dry-run): lista de columnas separadas por espacios múltiples."""
    rows = []
    for line in output.splitlines():
        if re.match(r"^(wm-w|fo\d\d|ws\d\d-[me])\s", line):
            rows.append(re.split(r"\s{2,}", line.strip()))
    return rows


def load_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def read_text(path):
    with open(path, encoding="utf-8") as f:
        return f.read()


def write_text(path, text):
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)


def save_json(data, path):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f)


def read_stations(path=STATIONS):
    out = {}
    with open(path, encoding="utf-8") as f:
        lines = f.read().splitlines()
    for line in lines:
        line = line.strip()
        if line and not line.startswith("#"):
            ws, loc, city = [x.strip() for x in line.split("|")]
            out[ws] = (loc, city)
    return out


# ==============================================================================
# PARTE 1: sin Docker
# ==============================================================================
class DryRunPlanTests(unittest.TestCase):
    def setUp(self):
        # Sin configuración local ni estado previo que altere el plan
        for f in ("deploy/lab.local.conf", "deploy/estaciones.local.conf"):
            if os.path.exists(os.path.join(ROOT, f)):
                self.skipTest(f"existe {f}: el plan dependería de la configuración local")

    def test_01_pc2_plan_for_1_2_7_20_stations(self):
        stations = read_stations()
        for n in (1, 2, 7, 20):
            r = run_lab("pc2", "up", "--ws", str(n), "--dry-run")
            self.assertEqual(r.returncode, 0, r.stderr)
            rows = plan_rows(r.stdout)
            self.assertEqual(len(rows), 2 * n, f"{n} estaciones => {2 * n} componentes")
            ids = [f"WS-{i:02d}" for i in range(1, n + 1)]
            monitors = [row for row in rows if row[0].endswith("-m")]
            engines = [row for row in rows if row[0].endswith("-e")]
            self.assertEqual([m[2] for m in monitors], ids)
            self.assertEqual([e[2] for e in engines], ids)
            self.assertEqual([m[1] for m in monitors], [f"wm_ws{i:02d}_m" for i in range(1, n + 1)])
            ports = [int(m[3]) for m in monitors]
            self.assertEqual(ports, [6000 + i for i in range(1, n + 1)])
            self.assertEqual(len(set(ports)), n, "puertos de Monitor únicos")
            self.assertEqual([int(e[3]) for e in engines], ports, "cada Engine usa el puerto de su Monitor")
            self.assertEqual([m[4] for m in monitors], [stations[ws][0] for ws in ids])
        print("  -> TEST 1 SUPERADO: plan de PC 2 para 1, 2, 7 y 20 estaciones (IDs, contenedores, puertos y ubicaciones).")

    def test_02_pc1_plan_for_1_2_7_20_operators(self):
        stations = read_stations()
        for n in (1, 2, 7, 20):
            r = run_lab("pc1", "up", "--fo", str(n), "--ws", str(n), "--dry-run")
            self.assertEqual(r.returncode, 0, r.stderr)
            rows = plan_rows(r.stdout)
            self.assertEqual(rows[0][0], "wm-w", "WM_W se mantiene en el PC 1")
            fos = rows[1:]
            self.assertEqual([f[2] for f in fos], [f"FO-{i:02d}" for i in range(1, n + 1)])
            self.assertEqual([f[1] for f in fos], [f"wm_fo{i:02d}" for i in range(1, n + 1)])
            for i in range(1, n + 1):
                ws = f"WS-{i:02d}"
                self.assertRegex(r.stdout, rf"\n\s+{ws}\s+{re.escape(stations[ws][1])}\n")
            self.assertNotIn(f"WS-{n + 1:02d} ", r.stdout)
            self.assertIn("límite gratuito: 60", r.stdout)
            self.assertNotIn("AVISO", r.stdout)
        print("  -> TEST 2 SUPERADO: plan de PC 1 (WM_W + 1, 2, 7 y 20 operarios y ciudades de sus estaciones).")

    def test_03_default_plan_keeps_two_and_two(self):
        env = {"HOME": tempfile.mkdtemp()}
        with tempfile.TemporaryDirectory() as d:
            # Copia mínima sin data/lab_state: la primera vez se usan 2 FO y 2 WS, como antes
            for rel in ("deploy/lab.sh", "deploy/lab.conf", "deploy/lab_check.py", "deploy/estaciones.conf", "docker_run.sh"):
                os.makedirs(os.path.dirname(os.path.join(d, rel)), exist_ok=True)
                shutil.copy(os.path.join(ROOT, rel), os.path.join(d, rel))
            r1 = subprocess.run(["bash", os.path.join(d, "deploy/lab.sh"), "pc1", "up", "--dry-run"],
                                cwd=d, capture_output=True, text=True, env={**os.environ, **env})
            r2 = subprocess.run(["bash", os.path.join(d, "deploy/lab.sh"), "pc2", "up", "--dry-run"],
                                cwd=d, capture_output=True, text=True, env={**os.environ, **env})
            self.assertEqual([r[0] for r in plan_rows(r1.stdout)], ["wm-w", "fo01", "fo02"])
            self.assertEqual([r[0] for r in plan_rows(r2.stdout)], ["ws01-m", "ws01-e", "ws02-m", "ws02-e"])
            self.assertIn("6001", r2.stdout)
            self.assertIn("Madrid Centro", r2.stdout)
            self.assertIn("Sevilla Sur", r2.stdout)
            self.assertFalse(os.path.exists(os.path.join(d, "data", "lab_state")), "--dry-run no guarda estado")
        print("  -> TEST 3 SUPERADO: sin opciones se mantienen 2 FO y 2 WS con los puertos y ubicaciones anteriores.")

    def test_04_invalid_counts_and_options_are_rejected(self):
        cases = [
            (("pc1", "up", "--fo", "0"), "de 1 a 20"),
            (("pc1", "up", "--fo", "21"), "de 1 a 20"),
            (("pc2", "up", "--ws", "21"), "de 1 a 20"),
            (("pc2", "up", "--ws", "siete"), "de 1 a 20"),
            (("pc2", "up", "--ws", "-3"), "de 1 a 20"),
            (("pc2", "up", "--fo", "3"), "solo se usa en pc1"),
            (("pc1", "up", "--fo"), "de 1 a 20"),          # '--dry-run' no es un número
            (("pc1", "up", "--otra"), "opción desconocida"),
        ]
        for args, msg in cases:
            r = run_lab(*args, "--dry-run")
            self.assertNotEqual(r.returncode, 0, args)
            self.assertIn(msg, r.stderr, args)
            self.assertEqual(plan_rows(r.stdout), [], f"{args}: no debe mostrarse ni ejecutarse ningún plan")
        r = run_lab("pc1", "up", "--fo=7", "--ws=5", "--dry-run")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(len(plan_rows(r.stdout)), 8)
        print("  -> TEST 4 SUPERADO: cantidades fuera de 1..20, texto, --fo en PC 2 y opciones desconocidas rechazadas.")


class StationsAndCitiesTests(unittest.TestCase):
    def test_05_stations_file_covers_20_with_3_cities(self):
        st = read_stations()
        self.assertEqual(list(st), [f"WS-{i:02d}" for i in range(1, 21)])
        self.assertTrue(all(loc and city for loc, city in st.values()))
        self.assertEqual(len({loc for loc, _ in st.values()}), 20, "ubicaciones distintas")
        cities = {c.lower() for _, c in st.values()}
        self.assertEqual(cities, {"madrid", "seville", "valencia"})
        for n in range(1, 21):   # con cualquier cantidad, como máximo 45 consultas/min (margen frente a 60)
            distinct = {st[f"WS-{i:02d}"][1].lower() for i in range(1, n + 1)}
            self.assertLessEqual(len(distinct) * 60 / 4.0, 45)
        counts = [sum(1 for _, c in st.values() if c.lower() == x) for x in sorted(cities)]
        self.assertEqual(sorted(counts), [6, 7, 7], "reparto equilibrado entre las 3 ciudades")
        for i in range(1, 21):   # cada ubicación corresponde a su ciudad
            loc, city = st[f"WS-{i:02d}"]
            self.assertTrue(loc.startswith({"Madrid": "Madrid", "Seville": "Sevilla", "Valencia": "Valencia"}[city]))
        self.assertEqual(st["WS-01"], ("Madrid Centro", "Madrid"))   # configuración anterior conservada
        self.assertEqual(st["WS-02"], ("Sevilla Sur", "Seville"))
        print("  -> TEST 5 SUPERADO: estaciones.conf con WS-01..WS-20 repartidas entre Madrid, Sevilla y Valencia (<= 45 consultas/min).")

    def gen(self, out, n, *flags):
        return subprocess.run([sys.executable, CHECK, "gen-cities", STATIONS, out, str(n), *flags],
                              capture_output=True, text=True)

    def test_06_gen_cities_preserves_runtime_changes_and_resets(self):
        with tempfile.TemporaryDirectory() as d:
            out = os.path.join(d, "ciudades.json")
            r = self.gen(out, 5)
            self.assertEqual(r.returncode, 0, r.stdout)
            data = load_json(out)
            self.assertEqual(data, {"WS-01": "Madrid", "WS-02": "Seville", "WS-03": "Valencia",
                                    "WS-04": "Madrid", "WS-05": "Seville"})
            # Cambio en ejecución (menú de WM_W): se conserva al ampliar
            data["WS-03"] = "Madrid"
            save_json(data, out)
            r = self.gen(out, 8)
            data = load_json(out)
            self.assertEqual(len(data), 8)
            self.assertEqual(data["WS-03"], "Madrid")
            self.assertEqual(data["WS-08"], "Seville")
            self.assertIn("Se conservan las ciudades cambiadas en ejecución de: WS-03", r.stdout)
            # Sin cambios: el fichero no se reescribe (WM_W no ve una modificación)
            mtime = os.path.getmtime(out)
            time.sleep(0.05)
            r = self.gen(out, 8)
            self.assertIn("sin cambios", r.stdout)
            self.assertEqual(os.path.getmtime(out), mtime)
            # Reducir: se retiran las WS por encima de N
            self.gen(out, 3)
            self.assertEqual(list(load_json(out)), ["WS-01", "WS-02", "WS-03"])
            # --reset vuelve a estaciones.conf
            self.gen(out, 3, "--reset")
            self.assertEqual(load_json(out)["WS-03"], "Valencia")
        print("  -> TEST 6 SUPERADO: ciudades de WM_W generadas, cambios en ejecución conservados, reducción y --reset.")

    def test_07_gen_cities_warns_over_openweather_limit_and_validates(self):
        with tempfile.TemporaryDirectory() as d:
            conf = os.path.join(d, "est.conf")
            with open(conf, "w") as f:
                for i, c in enumerate(["Madrid", "Seville", "Valencia", "Bilbao", "London"], 1):
                    f.write(f"WS-{i:02d} | Zona {i} | {c}\n")
            out = os.path.join(d, "c.json")
            r = subprocess.run([sys.executable, CHECK, "gen-cities", conf, out, "5"], capture_output=True, text=True)
            self.assertEqual(r.returncode, 4)
            self.assertIn("75 consultas/min", r.stdout)
            self.assertIn("máximo son 4 ciudades distintas", r.stdout)
            r = subprocess.run([sys.executable, CHECK, "gen-cities", conf, out, "4", "--reset"], capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, "4 ciudades no superan el límite")
            self.assertIn("justo el límite gratuito", r.stdout)
            r = subprocess.run([sys.executable, CHECK, "gen-cities", conf, out, "3", "--reset"], capture_output=True, text=True)
            self.assertEqual(r.returncode, 0)
            self.assertNotIn("AVISO", r.stdout)
            self.assertIn("45 consultas/min", r.stdout)
            r = subprocess.run([sys.executable, CHECK, "gen-cities", conf, out, "6"], capture_output=True, text=True)
            self.assertEqual(r.returncode, 1)
            self.assertIn("faltan", r.stdout)
            with open(conf, "a") as f:
                f.write("WS-06 | sin ciudad\n")
            r = subprocess.run([sys.executable, CHECK, "gen-cities", conf, out, "6"], capture_output=True, text=True)
            self.assertEqual(r.returncode, 1)
            self.assertIn("formato esperado", r.stdout)
        print("  -> TEST 7 SUPERADO: aviso por encima de 60 consultas/min, aviso en el límite (4 ciudades) y validación.")


class CentralOperatorsTests(unittest.TestCase):
    def test_08_central_registers_fo01_to_fo20_preserving_existing(self):
        import WM_Central
        tmp = tempfile.mkdtemp(prefix="wm_ops_")
        try:
            db = os.path.join(tmp, "central.db")
            # Base de datos anterior: operarios con nombres propios que deben conservarse
            con = sqlite3.connect(db)
            con.execute("CREATE TABLE operators (id TEXT PRIMARY KEY, name TEXT NOT NULL)")
            con.executemany("INSERT INTO operators VALUES (?, ?)",
                            [("FO-01", "Operario 1 - Juan Pérez"), ("FO-03", "Nombre propio"), ("FO-99", "Externo")])
            con.commit(); con.close()
            class FakeProducer:
                """Los hilos de Central siguen publicando tras retirar los parches: send() debe existir."""
                def send(self, *a, **kw):
                    return type("Done", (), {"get": lambda self, timeout=None: None})()

                def flush(self, *a, **kw):
                    pass

                def close(self, *a, **kw):
                    pass

            patches = [patch.object(WM_Central, "ensure_topics", lambda *a, **kw: None),
                       patch.object(WM_Central, "make_producer", lambda *a, **kw: FakeProducer()),
                       patch.object(WM_Central, "send_kafka", lambda *a, **kw: True)]
            for p in patches:
                p.start()
            try:
                c = WM_Central.WMCentral(socket_port=0, kafka_bootstrap="fake:9092", web_port=0, db_path=db,
                                         tls_cert=os.path.join(tmp, "c.pem"), tls_key=os.path.join(tmp, "k.pem"))
                c.log = lambda *a, **kw: None
                # Segundo arranque: idempotente
                WM_Central.WMCentral(socket_port=0, kafka_bootstrap="fake:9092", web_port=0, db_path=db,
                                     tls_cert=os.path.join(tmp, "c.pem"), tls_key=os.path.join(tmp, "k.pem"))
            finally:
                for p in reversed(patches):
                    p.stop()
            rows = dict(sqlite3.connect(db).execute("SELECT id, name FROM operators").fetchall())
            for n in range(1, 21):
                self.assertIn(f"FO-{n:02d}", rows)
            self.assertEqual(rows["FO-01"], "Operario 1 - Juan Pérez")
            self.assertEqual(rows["FO-03"], "Nombre propio")
            self.assertEqual(rows["FO-99"], "Externo", "los operarios existentes no se borran")
            self.assertEqual(rows["FO-20"], "Operario 20")
            self.assertEqual(len(rows), 21)
            # La validación de operarios no cambia: un operario no registrado sigue siendo rechazado
            ok, msg = c.request_watering("FO-77", "WS-01", 5, "127.0.0.1")
            self.assertFalse(ok)
            self.assertIn("no está registrado", msg)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
        print("  -> TEST 8 SUPERADO: Central da de alta FO-01..FO-20 sin tocar los existentes y sigue rechazando FO-77.")


class FrontAndScriptsTests(unittest.TestCase):
    def test_09_front_positions_for_20_stations_without_overlap(self):
        html = read_text(os.path.join(ROOT, "front", "public", "index.html"))
        block = html[html.index("const STATION_COORDINATES"):]
        block = block[:block.index("};")]
        pos = {m[0]: (int(m[1]), int(m[2])) for m in re.findall(r'"(WS-\d\d)":\s*\{\s*x:\s*(\d+),\s*y:\s*(\d+)', block)}
        self.assertEqual(sorted(pos), [f"WS-{i:02d}" for i in range(1, 21)])

        def box(x, y):        # marcador (halo de radio 22) + etiqueta a la derecha
            return (x - 24, y - 24, x + 66, y + 24)

        def overlap(a, b):
            return not (a[2] <= b[0] or b[2] <= a[0] or a[3] <= b[1] or b[3] <= a[1])
        labels = [(125, 62, 260, 86), (535, 62, 720, 86), (165, 322, 300, 346), (565, 322, 740, 346)]
        for ws in ("WS-17", "WS-18", "WS-19", "WS-20"):
            x, y = pos[ws]
            self.assertTrue(0 <= x - 24 and x + 66 <= 900 and 0 <= y - 24 and y + 24 <= 600, f"{ws} fuera del mapa")
            for other, (ox, oy) in pos.items():
                if other != ws:
                    self.assertFalse(overlap(box(x, y), box(ox, oy)), f"{ws} se solapa con {other}")
            for lb in labels:
                self.assertFalse(overlap(box(x, y), lb), f"{ws} se solapa con el nombre de un parque")
        print("  -> TEST 9 SUPERADO: posiciones de WS-01..WS-20 en el mapa; WS-17..WS-20 sin solaparse.")

    def test_10_docker_run_image_and_openweather_url(self):
        s = read_text(os.path.join(ROOT, "docker_run.sh"))
        self.assertIn('IMAGE_NAME="${WM_IMAGE:-wm_app}"', s)
        self.assertIn("-e OPENWEATHER_URL", s)
        r = subprocess.run(["bash", "-n", LAB], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        print("  -> TEST 10 SUPERADO: docker_run.sh con imagen configurable y OPENWEATHER_URL opcional; lab.sh sin errores de sintaxis.")


# ==============================================================================
# PARTE 2: integración con Docker real (entorno aislado)
# ==============================================================================
def docker_available():
    try:
        return subprocess.run(["docker", "info"], capture_output=True, timeout=20).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


RUN_DOCKER = os.getenv("WM_LAB_DOCKER_TEST") == "1"
IMG, PFX = "wm_lab_test", "wmlab"
PFX2 = "wmlabpcb"   # segundo "PC" del laboratorio (mismo Docker, otro prefijo y otros puertos locales)

FAKE_OW = r'''
import http.server, json, os, threading, time, urllib.parse
STATE = "/ow/state.json"; COUNTS = "/ow/counts.json"; lock = threading.Lock(); calls = []
class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        city = (urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query).get("q") or [""])[0]
        try: state = json.load(open(STATE))
        except Exception: state = {}
        st = state.get(city.lower(), {"temp": 20.0, "cond": "Clear"})
        with lock:
            calls.append((time.time(), city.lower())); now = time.time()
            recent = [c for t, c in calls if now - t < 60]
            json.dump({"total": len(calls), "last_60s": len(recent), "first": calls[0][0], "now": now,
                       "by_city": {c: sum(1 for _, x in calls if x == c) for c in set(x for _, x in calls)}},
                      open(COUNTS + ".tmp", "w")); os.replace(COUNTS + ".tmp", COUNTS)
        body = json.dumps({"name": city, "main": {"temp": st["temp"]},
                           "weather": [{"main": st["cond"], "description": st["cond"].lower()}]}).encode()
        self.send_response(200); self.send_header("Content-Length", str(len(body))); self.end_headers()
        self.wfile.write(body)
http.server.ThreadingHTTPServer(("127.0.0.1", 18085), H).serve_forever()
'''

MENU = r'''
import os, pty, select, sys, time
name, cmds = sys.argv[1], sys.argv[2:]
pid, fd = pty.fork()
if pid == 0:
    os.execvp("docker", ["docker", "attach", "--sig-proxy=false", name])
def pump(t):
    end = time.time() + t
    while time.time() < end:
        r, _, _ = select.select([fd], [], [], 0.1)
        if r:
            try: os.read(fd, 65536)
            except OSError: return
pump(2.0)
for c in cmds:
    os.write(fd, (c + "\r").encode()); pump(1.0)
os.write(fd, b"\x10\x11"); pump(1.0)
end = time.time() + 20
while time.time() < end:
    try:
        if os.waitpid(pid, os.WNOHANG)[0]: break
    except ChildProcessError: break
    pump(0.5)
else:
    os.kill(pid, 9); os.waitpid(pid, 0)
'''


def sh(cmd, timeout=300, check=True, **kw):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout, **kw)
    if check and r.returncode != 0:
        raise AssertionError(f"Falló: {cmd}\n{r.stdout[-2000:]}\n{r.stderr[-2000:]}")
    return r


@unittest.skipUnless(RUN_DOCKER, "integración con Docker: ejecute con WM_LAB_DOCKER_TEST=1")
class LabScalingDockerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not docker_available():
            raise unittest.SkipTest("Docker no disponible")
        existing = sh(f"docker ps -a --filter name={PFX}_ --format '{{{{.Names}}}}'").stdout.split() + \
            sh(f"docker ps -a --filter name={PFX2}_ --format '{{{{.Names}}}}'").stdout.split()
        if existing:
            raise unittest.SkipTest(f"ya existen contenedores {PFX}_*: {existing[:5]} (no se tocan)")
        cls.tmp = tempfile.mkdtemp(prefix="wm_labtest_")
        cls.addClassCleanup(cls._cleanup)   # también si falla la preparación
        cls.repo = os.path.join(cls.tmp, "repo")
        cls.stack = os.path.join(cls.tmp, "stack")
        os.makedirs(os.path.join(cls.stack, "certs")); os.makedirs(os.path.join(cls.stack, "ow"))
        # Copia del árbol de trabajo (sin data/ ni secretos): lab.sh escribe data/ y WM_W/ en la copia
        files = sh("git ls-files -co --exclude-standard", cwd=ROOT).stdout.splitlines()
        for rel in files:
            if rel.startswith("data/") or not os.path.isfile(os.path.join(ROOT, rel)):
                continue
            dst = os.path.join(cls.repo, rel)
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copy2(os.path.join(ROOT, rel), dst)
        for rel in ("WM_W/api_key.txt", "WM_W/ciudades_despliegue.json", "deploy/lab.local.conf",
                    "deploy/estaciones.local.conf", ".env"):
            if os.path.exists(os.path.join(cls.repo, rel)):
                os.remove(os.path.join(cls.repo, rel))
        write_text(os.path.join(cls.tmp, "fake_ow.py"), FAKE_OW)
        write_text(os.path.join(cls.tmp, "menu.py"), MENU)
        save_json({}, os.path.join(cls.stack, "ow", "state.json"))
        sh(f"docker build -q -t {IMG} {cls.repo}", timeout=900)
        k = ("-e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller "
             "-e KAFKA_LISTENERS=PLAINTEXT://127.0.0.1:19094,CONTROLLER://127.0.0.1:19095 "
             "-e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:19094 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER "
             "-e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT "
             "-e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:19095 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 "
             "-e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 "
             "-e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0")
        sh(f"docker run -d --name {PFX}_kafka --network host {k} apache/kafka:3.8.0")
        sh(f"docker run -d --name {PFX}_ow --network host -v {cls.stack}/ow:/ow -v {cls.tmp}/fake_ow.py:/fake_ow.py:ro "
           f"{IMG} python /fake_ow.py")
        sh(f"docker run -d --name {PFX}_registry --network host -v {cls.stack}:/data {IMG} python WM_Registry/WM_Registry.py "
           f"5521 --db /data/registry.db --cert /data/certs/registry_cert.pem --key /data/certs/registry_key.pem")
        cls._wait(lambda: "Kafka Server started" in sh(f"docker logs {PFX}_kafka 2>&1", check=False).stdout, 90)
        cls._wait(lambda: os.path.isfile(os.path.join(cls.stack, "certs", "registry_cert.pem")), 30)
        import secrets
        weather = secrets.token_urlsafe(24)
        env = dict(os.environ, WMT_ADMIN=secrets.token_urlsafe(24), WMT_WEATHER=weather)
        cls.admin_token = env["WMT_ADMIN"]
        sh(f"docker run -d --name {PFX}_central --network host -v {cls.stack}:/data -e WM_ADMIN_TOKEN=\"$WMT_ADMIN\" "
           f"-e WM_WEATHER_TOKEN=\"$WMT_WEATHER\" -e WM_REGISTRY_URL=https://127.0.0.1:5521 "
           f"-e WM_REGISTRY_CA=/data/certs/registry_cert.pem {IMG} python WM_Central/WM_Central.py 5011 127.0.0.1:19094 "
           f"--web-port 8091 --db /data/central.db --cert /data/certs/central_cert.pem --key /data/certs/central_key.pem",
           env=env)
        cls._wait(lambda: "Sockets TLS escuchando" in sh(f"docker logs {PFX}_central 2>&1", check=False).stdout, 60)

        def fp(path):
            import hashlib, ssl
            return hashlib.sha256(ssl.PEM_cert_to_DER_cert(read_text(path))).hexdigest()
        with open(os.path.join(cls.repo, "deploy", "lab.local.conf"), "w") as f:
            f.write(f'CENTRAL_HOST="127.0.0.1"\nCENTRAL_TLS_PORT="5011"\nREGISTRY_PORT="5521"\nAPI_PORT="8091"\n'
                    f'KAFKA_BOOTSTRAP="127.0.0.1:19094"\n'
                    f'CENTRAL_CERT_SHA256="{fp(os.path.join(cls.stack, "certs", "central_cert.pem"))}"\n'
                    f'REGISTRY_CERT_SHA256="{fp(os.path.join(cls.stack, "certs", "registry_cert.pem"))}"\n')
        fd = os.open(os.path.join(cls.repo, ".env"), os.O_WRONLY | os.O_CREAT, 0o600)
        os.write(fd, (f"WM_WEATHER_TOKEN={weather}\nOPENWEATHER_API_KEY=clave-de-prueba\n"
                      f"OPENWEATHER_URL=http://127.0.0.1:18085/data/2.5/weather\n").encode())
        os.close(fd)
        cls.env = {"WM_IMAGE": IMG, "WM_LAB_PREFIX": PFX}
        assert os.path.realpath(cls.repo) != os.path.realpath(ROOT)
        r = run_lab("setup", "pc2", cwd=cls.repo, env_extra=cls.env, timeout=600)
        assert r.returncode == 0, r.stdout + r.stderr

    @classmethod
    def _cleanup(cls):
        names = sh(f"docker ps -a --filter name={PFX}_ --format '{{{{.Names}}}}'", check=False).stdout.split() + \
            sh(f"docker ps -a --filter name={PFX2}_ --format '{{{{.Names}}}}'", check=False).stdout.split()
        if names:
            sh("docker rm -f " + " ".join(names), check=False, timeout=300)
        shutil.rmtree(getattr(cls, "tmp", ""), ignore_errors=True)

    @staticmethod
    def _wait(cond, timeout):
        end = time.time() + timeout
        while time.time() < end:
            if cond():
                return True
            time.sleep(1)
        raise AssertionError("tiempo de espera agotado")

    def lab(self, *args, timeout=900):
        return run_lab(*args, cwd=self.repo, env_extra=self.env, timeout=timeout)

    def api(self, path):
        r = sh(f"docker run --rm --network host {IMG} python -c \"import urllib.request,sys;"
               f"sys.stdout.write(urllib.request.urlopen('http://127.0.0.1:8091{path}',timeout=5).read().decode())\"")
        return json.loads(r.stdout)

    def started(self, comp):
        return sh(f"docker inspect -f '{{{{.State.StartedAt}}}}' {PFX}_{comp.replace('-', '_')}").stdout.strip()

    def menu(self, comp, *cmds):
        sh(f"{sys.executable} {self.tmp}/menu.py {PFX}_{comp} " + " ".join(f"'{c}'" for c in cmds), timeout=60)

    def watering_done(self, fo, ws, since="90s"):
        out = sh(f"docker logs --since {since} {PFX}_{fo} 2>&1", check=False).stdout
        return f"RESUMEN DEL SERVICIO [{ws}]" in out

    def test_20_full_scaling_1_7_20(self):
        # --- 1 instancia -----------------------------------------------------------------------
        r = self.lab("pc2", "up", "--ws", "1"); self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        r = self.lab("pc1", "up", "--fo", "1", "--ws", "1"); self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("Todos los componentes están en marcha y conectados", r.stdout)
        # --- de 1 a 7: sin reiniciar ni duplicar --------------------------------------------------
        before = {c: self.started(c) for c in ("ws01-m", "ws01-e", "wm-w", "fo01")}
        r = self.lab("pc2", "up", "--ws", "7"); self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(r.stdout.count("creado y arrancado"), 12)
        r = self.lab("pc1", "up", "--fo", "7", "--ws", "7"); self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(r.stdout.count("creado y arrancado"), 6)
        self.assertEqual({c: self.started(c) for c in before}, before, "los componentes existentes no se reinician")
        time.sleep(6)
        self.menu("fo07", "r WS-07 5")
        self._wait(lambda: self.watering_done("fo07", "WS-07"), 40)
        # --- de 7 a 20 -----------------------------------------------------------------------------
        before = {c: self.started(c) for c in ("ws07-m", "ws07-e", "fo07")}
        r = self.lab("pc2", "up", "--ws", "20"); self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        r = self.lab("pc1", "up", "--fo", "20", "--ws", "20"); self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("20 WS en WM_W/ciudades_despliegue.json, 20 notificadas a Central", r.stdout)
        self.assertEqual({c: self.started(c) for c in before}, before)
        names = sh(f"docker ps --filter name={PFX}_ --format '{{{{.Names}}}}'").stdout.split()
        lab_names = [n for n in names if re.match(rf"{PFX}_(fo\d\d|ws\d\d_[me]|wm_w)$", n)]
        self.assertEqual(len(lab_names), 61, "WM_W + 20 FO + 20 Monitores + 20 Engines, sin duplicados")
        # --- Central: 20 WS autenticadas y disponibles, 20 operarios -------------------------------
        stations = {s["id"]: s for s in self.api("/api/stations")}
        for i in range(1, 21):
            s = stations[f"WS-{i:02d}"]
            self.assertTrue(s["monitor_connected"] and s["has_key"], s)
            self.assertEqual(s["status"], "DISPONIBLE")
        self.assertTrue({f"FO-{i:02d}" for i in range(1, 21)} <= {o["id"] for o in self.api("/api/operators")})
        st = self.lab("pc2", "status")
        self.assertEqual(st.returncode, 0, st.stdout)
        self.assertEqual(st.stdout.count("autenticado en Central"), 20)
        self.assertEqual(st.stdout.count("enlazado con su Monitor"), 20)
        # --- Meteorología de las 20 estaciones y alerta por ciudad -------------------------------
        time.sleep(6)
        w = self.api("/api/weather")["weather_status"]
        cities = read_stations()
        self.assertEqual({k: v["city"] for k, v in w.items() if k.startswith("WS-")},
                         {f"WS-{i:02d}": cities[f"WS-{i:02d}"][1] for i in range(1, 21)})
        # Ritmo real de consultas a OpenWeather con 20 WS: 3 ciudades => 45/min (límite gratuito: 60)
        c0 = load_json(os.path.join(self.stack, "ow", "counts.json"))
        time.sleep(40)
        c1 = load_json(os.path.join(self.stack, "ow", "counts.json"))
        rate = (c1["total"] - c0["total"]) / (c1["now"] - c0["now"]) * 60
        print(f"\n  Consultas a OpenWeather con 20 WS: {rate:.1f}/min")
        self.assertLessEqual(rate, 47.0)
        self.assertEqual(set(c1["by_city"]), {"madrid", "seville", "valencia"})
        save_json({"valencia": {"temp": -4.0, "cond": "Snow"}}, os.path.join(self.stack, "ow", "state.json"))
        valencia = {f"WS-{i:02d}" for i in range(1, 21) if cities[f"WS-{i:02d}"][1] == "Valencia"}
        self._wait(lambda: set(self.api("/api/weather")["weather_alerts"]) == valencia, 20)
        save_json({}, os.path.join(self.stack, "ow", "state.json"))
        self._wait(lambda: not self.api("/api/weather")["weather_alerts"], 20)
        self._wait(lambda: all(s["status"] == "DISPONIBLE" for s in self.api("/api/stations")), 20)
        # --- 20 riegos simultáneos: FO-n -> WS-(21-n) ------------------------------------------------
        procs = [subprocess.Popen([sys.executable, f"{self.tmp}/menu.py", f"{PFX}_fo{n:02d}", f"r WS-{21 - n:02d} 8"],
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for n in range(1, 21)]
        time.sleep(4)
        stats = sh("docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}'").stdout
        for p in procs:
            p.wait(timeout=60)
        self._wait(lambda: all(self.watering_done(f"fo{n:02d}", f"WS-{21 - n:02d}") for n in range(1, 21)), 60)
        hist = self.api("/api/history")
        pairs = {(h["operator_id"], h["ws_id"]) for h in hist}
        self.assertTrue(pairs >= {(f"FO-{n:02d}", f"WS-{21 - n:02d}") for n in range(1, 21)}, pairs)
        self._report_resources(stats)
        # --- Persistencia de credenciales y gestión individual -------------------------------------
        digest = lambda: sh(f"docker run --rm -v {self.repo}/data:/d:ro {IMG} sha256sum /d/credentials/WS-07.cred").stdout.split()[0]
        d0 = digest()
        other = self.started("ws08-m")
        r = self.lab("pc2", "restart", "ws07"); self.assertEqual(r.returncode, 0, r.stdout)
        r = self.lab("pc2", "down", "ws07"); self.assertEqual(r.returncode, 0, r.stdout)
        r = self.lab("pc2", "start", "ws07"); self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("creado y arrancado", r.stdout)
        self.assertEqual(digest(), d0, "la credencial se conserva al reiniciar y al recrear el contenedor")
        self.assertNotIn("Alta completada", sh(f"docker logs {PFX}_ws07_m 2>&1").stdout)
        self.assertEqual(self.started("ws08-m"), other, "las demás estaciones no se ven afectadas")
        # --- Pedir menos de lo que hay en marcha: no se detiene nada -------------------------------
        r = self.lab("pc2", "up", "--ws", "5")
        self.assertIn("ws06 ws07 ws08", r.stdout)
        self.assertEqual(len(sh(f"docker ps --filter name={PFX}_ws --format x").stdout.split()), 40)
        print("  -> TEST 20 SUPERADO: 1 -> 7 -> 20 FO/WS reales, autenticación, enlace, clima, 20 riegos simultáneos y persistencia.")

    def api_post(self, path, body):
        code = ("import json,os,sys,urllib.request;req=urllib.request.Request('http://127.0.0.1:8091%s',"
                "data=sys.stdin.read().encode(),method='POST',headers={'Content-Type':'application/json',"
                "'X-Admin-Token':os.environ['T']});print(urllib.request.urlopen(req,timeout=5).read().decode())" % path)
        r = subprocess.run(["docker", "run", "--rm", "-i", "--network", "host", "-e", "T", IMG, "python", "-c", code],
                           input=json.dumps(body), capture_output=True, text=True, timeout=60,
                           env=dict(os.environ, T=self.admin_token))
        assert r.returncode == 0, r.stdout + r.stderr
        return json.loads(r.stdout)

    def test_21_ephemeral_pcs_recovery_transfer_and_scaling_1_5_6_10_20(self):
        """PC apagado sin copia -> PC limpio recupera con la frase -> 1, 5, 6, 10 y 20 WS operativas ->
        transferencia a mitad de sesión al otro PC sin bucles -> riego y revocación con 'k'."""
        import secrets
        phrase = "frase " + secrets.token_urlsafe(18)
        # 0. Administración (una vez): frase de recuperación en el Registry (por stdin, nunca argumento)
        r = subprocess.run(["docker", "exec", "-i", f"{PFX}_registry", "python", "WM_Registry/WM_Registry.py",
                            "--db", "/data/registry.db", "--set-recovery-passphrase"],
                           input=phrase + "\n", capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertNotIn(phrase, r.stdout + r.stderr)
        hist_before = len(self.api("/api/history"))
        # 1. Fin de sesión del PC A: se apaga SIN copia (se borran sus credenciales) y pasan "días"
        r = self.lab("pc2", "down"); self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("no hace falta copiar credenciales", r.stdout)
        sh(f"docker run --rm -v {self.repo}/data:/d {IMG} rm -rf /d/credentials /d/credentials_reserva /d/engine_state")
        sh(f"docker exec {PFX}_registry python -c \"import sqlite3;c=sqlite3.connect('/data/registry.db');"
           f"c.execute(\\\"UPDATE registry_stations SET expires_at='2026-01-01T00:00:00'\\\");c.commit()\"")
        # 2. PC B completamente limpio: copia sin data/, sin estado y con otros puertos locales
        repo2 = os.path.join(self.tmp, "repo_pc_b")
        shutil.copytree(self.repo, repo2, ignore=shutil.ignore_patterns("data", "lab_state.local", ".env", "api_key.txt",
                                                                        "ciudades_despliegue.json"))
        with open(os.path.join(repo2, "deploy", "lab.local.conf"), "a") as f:
            f.write('WS_PORT_BASE="6100"\n')
        env2 = {"WM_IMAGE": IMG, "WM_LAB_PREFIX": PFX2}
        lab2 = lambda *a, **kw: run_lab(*a, cwd=repo2, env_extra={**env2, **kw}, timeout=900)
        r = lab2("setup", "pc2", WM_RECOVERY_PASSPHRASE=phrase)
        out = r.stdout + r.stderr
        self.assertEqual(r.returncode, 0, out)
        self.assertEqual(out.count(": RECUPERADA"), 20, out)
        self.assertNotIn(phrase, out)
        for n in (1, 5, 6, 10, 20):
            r = lab2("pc2", "up", "--ws", str(n))
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
            self.assertRegex(r.stdout, rf"Estaciones operativas según Central:\s+{n}/{n}")
        stations = {s["id"]: s for s in self.api("/api/stations")}
        self.assertTrue(all(stations[f"WS-{i:02d}"]["monitor_connected"] for i in range(1, 21)))
        # 3. Cambio de PC a mitad de sesión: WS-01 y WS-02 vuelven al PC A (transferencia confirmada)
        r = run_lab("recover", "WS-01,WS-02", cwd=self.repo,
                    env_extra={**self.env, "WM_RECOVERY_PASSPHRASE": phrase})
        self.assertEqual(r.returncode, 3, r.stdout + r.stderr)
        self.assertIn("ACTIVA en otro equipo", r.stdout)
        r = run_lab("recover", "WS-01,WS-02", "--transferir", cwd=self.repo,
                    env_extra={**self.env, "WM_RECOVERY_PASSPHRASE": phrase})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(r.stdout.count("TRANSFERIDA a este equipo"), 2, r.stdout)
        r = self.lab("pc2", "up", "--ws", "2")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertRegex(r.stdout, r"Estaciones operativas según Central:\s+2/2")
        self._wait(lambda: "TRANSFERIDO" in sh(f"docker logs {PFX2}_ws01_m 2>&1", check=False).stdout, 30)
        st = lab2("pc2", "status", "ws01")
        self.assertNotEqual(st.returncode, 0)
        self.assertIn("rechazo definitivo", st.stdout)
        # Sin bucle de expulsiones: WS-01 sigue conectada con el Monitor del PC A durante 15 s
        auth_a = sh(f"docker logs {PFX}_ws01_m 2>&1").stdout.count("Autenticado en Central")
        for _ in range(15):
            self.assertTrue({s["id"]: s for s in self.api("/api/stations")}["WS-01"]["monitor_connected"])
            time.sleep(1)
        self.assertEqual(sh(f"docker logs {PFX}_ws01_m 2>&1").stdout.count("Autenticado en Central"), auth_a)
        self.assertEqual(sh(f"docker logs {PFX2}_ws01_m 2>&1").stdout.count("TRANSFERIDO"), 1, "el antiguo no reintenta")
        # 4. Riego en la estación transferida (FO del PC 1) y la WS-03 del PC B sigue operativa
        self.menu("fo01", "r WS-01 5")
        self._wait(lambda: self.watering_done("fo01", "WS-01", since="60s"), 60)
        self.assertTrue({s["id"]: s for s in self.api("/api/stations")}["WS-03"]["monitor_connected"])
        # 5. Restaurar claves desde Central y re-autenticación con la opción 'k' del Monitor
        self.api_post("/api/action", {"action": "revoke_keys", "ws": "WS-01"})
        self._wait(lambda: {s["id"]: s for s in self.api("/api/stations")}["WS-01"]["status"] == "FUERA DE SERVICIO", 20)
        self.menu("ws01_m", "k")
        self._wait(lambda: {s["id"]: s for s in self.api("/api/stations")}["WS-01"]["status"] == "DISPONIBLE", 30)
        # 6. Historial conservado
        self.assertGreaterEqual(len(self.api("/api/history")), hist_before + 1)
        lab2("pc2", "down")
        print("  -> TEST 21 SUPERADO: PC sin copia -> PC limpio recupera 20 WS; 1/5/6/10/20 operativas; transferencia "
              "sin bucles; riego y 'k' tras revocar; historial conservado.")

    def _report_resources(self, stats):
        groups = {}
        for line in stats.splitlines():
            name, cpu, mem = line.split()[:3]
            if not name.startswith(f"{PFX}_"):
                continue
            v = float(re.match(r"[\d.]+", mem).group())
            v = v * 1024 if "GiB" in mem else (v / 1024 if "KiB" in mem else v)
            g = re.sub(r"\d\d", "NN", name[len(PFX) + 1:])
            groups.setdefault(g, []).append((float(cpu.rstrip("%")), v))
        print("\n  Recursos durante 20 riegos simultáneos (docker stats):")
        for g, v in sorted(groups.items()):
            print(f"    {g:9} n={len(v):2}  CPU {sum(c for c, _ in v):6.1f}%  RAM {sum(m for _, m in v):7.1f} MiB")


if __name__ == "__main__":
    unittest.main(verbosity=2)
