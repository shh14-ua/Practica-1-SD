#!/usr/bin/env python3
"""
Pruebas del despliegue robusto de deploy/lab.sh (sin Docker real ni AWS: un 'docker' simulado con estado
guarda contenedores, variables de entorno y logs; WM_Registry es real, por HTTPS, con certificado temporal).

  1. Diagnóstico de red clasificado: TIMEOUT, RECHAZADA, DNS, TLS, CERTIFICADO y HTTP (lab_check.py).
  2. Kafka: el timeout de red se distingue de un broker detenido (sin preguntar a Kafka si no hay TCP).
  3. Cantidades en deploy/lab_state.local (sin sudo, aunque data/ no sea escribible) y lectura del
     formato antiguo data/lab_state.
  4. Token de WM_W: rechazo -> despliegue INCOMPLETO; 'setup pc1 --token' sin mostrarlo, con copia del .env
     fuera del repositorio; 'restart wm-w' recrea WM_W con el token nuevo sin tocar los FO; con el mismo
     token no se recrea.
  5. Estados por el ÚLTIMO mensaje del log (sin falsos positivos por mensajes antiguos).
  6. pc2: credencial no vigente -> esa WS no arranca (ni su Engine); las demás sí; un rechazo definitivo
     tras arrancar impide arrancar su Engine; el resumen separa contenedores, Monitors y Engines.
  7. Red caída en 'restart': no se detiene nada.
  8. 'pc2 stop' ofrece la copia cifrada al final (sin terminal solo avisa; nunca sobrescribe).
  9. Registry inaccesible: no se da ninguna credencial por vigente.
 10-15. PCs efímeros con la frase de recuperación del equipo: PC limpio -> setup recupera -> up operativo
     según Central -> stop sin copia; frase incorrecta; transferencia solo confirmada; 'up' recupera lo que
     falta; contenedores 'Up' no bastan; puertos bloqueados por la red.
"""
import hashlib
import json
import os
import shutil
import socket
import ssl
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "deploy"))
import lab_check  # noqa: E402
import test_lab_creds as tlc  # noqa: E402  (WM_Registry real por HTTPS)

TOKEN_OK = "token-central-correcto-0123456789abcdef"
TOKEN_BAD = "token-antiguo-incorrecto-fedcba9876543210"

# ------------------------------------------------------------------------------------------------
# docker simulado con estado
# ------------------------------------------------------------------------------------------------
FAKE_DOCKER = r'''#!/usr/bin/env python3
import json, os, subprocess, sys, time
args = sys.argv[1:]
STATE = os.environ["FAKE_STATE"]
with open(os.environ["FAKE_DOCKER_LOG"], "a") as f:
    f.write(" ".join(args) + "\n")
def load():
    try:
        return json.load(open(STATE))
    except Exception:
        return {}
def save(s):
    json.dump(s, open(STATE, "w"))
def behaviour(name, c):
    """Log del contenedor desde su arranque, según FAKE_BEHAVIOUR (por nombre) o, para WM_W, según el token."""
    if name.endswith("_wm_w"):
        ok = c["env"].get("WM_WEATHER_TOKEN", "") == os.environ.get("FAKE_CENTRAL_TOKEN", "")
        cities = {}
        try:
            cities = json.load(open(os.path.join(os.environ["FAKE_ROOT"], "WM_W", "ciudades_despliegue.json")))
        except Exception:
            pass
        lines = []
        for ws in sorted(cities):
            lines.append(f"[10:00:00] [WM_W] Comunicación con API_Central correcta para {ws} (http://x)." if ok else
                         f"[10:00:00] [WM_W] API_Central RECHAZA las notificaciones de {ws}: revise WM_WEATHER_TOKEN en WM_W y en Central.")
        return "\n".join(lines)
    beh = json.loads(os.environ.get("FAKE_BEHAVIOUR", "{}"))
    return beh.get(name, "")
s = load()
if not args:
    sys.exit(1)
cmd = args[0]
if cmd == "info" or cmd == "build" or cmd == "kill":
    sys.exit(0)
if cmd == "images":
    print(os.environ.get("FAKE_IMAGE_ID", "sha256:fake")); sys.exit(0)
if cmd == "inspect":
    fmt = args[args.index("-f") + 1] if "-f" in args else ""
    name = args[-1]
    if name not in s:
        sys.exit(1)
    c = s[name]
    if ".State.Status" in fmt: print(c["status"])
    elif ".State.StartedAt" in fmt: print(c["started"])
    elif ".Config.Env" in fmt: print("\n".join(f"{k}={v}" for k, v in c["env"].items()))
    elif ".Args" in fmt: print(" ".join(c["args"][2:]))
    elif ".Image" in fmt: print(c.get("image", ""))
    sys.exit(0)
if cmd == "ps":
    filters = [args[i + 1] for i, a in enumerate(args) if a == "--filter"]
    out = []
    for name, c in sorted(s.items()):
        if "-a" not in args and c["status"] != "running":
            continue
        okf = True
        for flt in filters:
            if flt.startswith("name=^"):
                okf &= name == flt[len("name=^"):].rstrip("$")
            elif flt == "status=running":
                okf &= c["status"] == "running"
        if okf:
            out.append(("Up 3 seconds" if c["status"] == "running" else "Exited (0) 1 second ago")
                       if "{{.Status}}" in args else name)
    print("\n".join(out)); sys.exit(0)
if cmd == "logs":
    name = args[-1]
    print(s.get(name, {}).get("logs", "")); sys.exit(0)
if cmd in ("stop", "start", "rm"):
    for name in [a for a in args[1:] if not a.startswith("-") and a not in ("5",)]:
        if name not in s:
            continue
        if cmd == "stop": s[name]["status"] = "exited"
        elif cmd == "rm": del s[name]
        else:
            s[name]["status"] = "running"; s[name]["started"] = str(time.time())
            s[name]["logs"] = behaviour(name, s[name])
    save(s); sys.exit(0)
if cmd != "run":
    sys.exit(0)
# --- run ---------------------------------------------------------------------------------------
i, mounts, env, name, detached = 1, [], {}, None, False
while i < len(args) and args[i].startswith("-"):
    a = args[i]
    if a in ("-v", "--network", "--user", "-w", "-e", "--name", "--label"):
        val = args[i + 1]
        if a == "-v":
            src, dst = val.split(":")[:2]; mounts.append((dst, src))
        elif a == "-e":
            k, eq, v = val.partition("=")
            env[k] = v if eq else os.environ.get(k, "")
        elif a == "--name":
            name = val
        i += 2
    else:
        if "d" in a.lstrip("-") and not a.startswith("--"):
            detached = True
        i += 1
image = args[i]; rest = args[i + 1:]
if detached and name:
    if name in s:
        print(f"conflicto: {name} ya existe", file=sys.stderr); sys.exit(125)
    c = {"status": "running", "env": env, "args": rest, "started": str(time.time()), "logs": "",
         "image": os.environ.get("FAKE_IMAGE_ID", "sha256:fake")}
    s[name] = c; c["logs"] = behaviour(name, c); save(s); sys.exit(0)
# ayudantes efímeros (--rm): comprobaciones de red simuladas (FAKE_NET) o ejecución real del script
net = json.loads(os.environ.get("FAKE_NET", "{}"))
if len(rest) >= 3 and rest[1].endswith("lab_check.py") and rest[2] == "check-weather-token":
    # API_Central simulada: GET /api/weather/auth compara con FAKE_CENTRAL_TOKEN (404 = Central anterior)
    token = sys.stdin.readline().strip()
    if os.environ.get("FAKE_WEATHER_AUTH") == "404":
        print("  Token de WM_W (WM_WEATHER_TOKEN) en Central: no verificable de antemano"); sys.exit(7)
    if token and token == os.environ.get("FAKE_CENTRAL_TOKEN", ""):
        print("  Token de WM_W (WM_WEATHER_TOKEN) en Central: ACEPTADO (HTTP 200)"); sys.exit(0)
    print("  Token de WM_W (WM_WEATHER_TOKEN) en Central: RECHAZADO (HTTP 401)"); sys.exit(5)
if len(rest) >= 4 and rest[1].endswith("lab_check.py") and rest[2] == "check-stations" and "check-stations" not in net:
    over = json.loads(os.environ.get("FAKE_STATIONS", "{}"))
    for ws in rest[4].split(","):
        print(f"{ws} {over.get(ws, 'OPERATIVA DISPONIBLE')}")
    sys.exit(0)
if len(rest) >= 3 and rest[1].endswith("lab_check.py") and rest[2] in net:
    rc, text = net[rest[2]]
    if text: print(text)
    sys.exit(rc)
def host(p):
    for dst, src in sorted(mounts, key=lambda m: -len(m[0])):
        if p == dst or p.startswith(dst + "/"):
            return src + p[len(dst):]
    return p
cmd2 = [sys.executable if c == "python" else host(c) for c in rest]
sys.exit(subprocess.run(cmd2).returncode)
'''

NET_OK = {
    "check-http": [0, "  API_Central http://x/api/status: correcto (HTTP 200)"],
    "check-kafka": [0, "  Kafka x:9092: correcto (el broker anuncia ['x:9092'])"],
    "check-tls": [0, "  Central TLS x: correcto (TLSv1.3, certificado validado)"],
    "busy-ports": [0, ""],
    "check-egress": [0, "  Salida a Internet por el puerto estándar 443: correcta. Si los puertos de AWS dan [TIMEOUT], la RED de este PC los bloquea"],
}


class LabEnv:
    """Copia aislada del repositorio + docker simulado. Nunca usa el Docker real ni el repositorio real."""

    def __init__(self, tmp, cert=None, registry_port=None):
        self.tmp = tmp
        self.root = os.path.join(tmp, "repo")
        os.makedirs(self.root)
        shutil.copytree(os.path.join(ROOT, "deploy"), os.path.join(self.root, "deploy"),
                        ignore=shutil.ignore_patterns("__pycache__", "*.local.conf", "lab_state.local"))
        shutil.copy2(os.path.join(ROOT, "docker_run.sh"), self.root)
        os.makedirs(os.path.join(self.root, "WM_W"))
        os.makedirs(os.path.join(self.root, "data", "certs"))
        conf = 'CENTRAL_HOST="127.0.0.1"\nAPI_PORT="8099"\nKAFKA_BOOTSTRAP="127.0.0.1:19099"\n'
        if cert:
            with open(cert, encoding="utf-8") as f:
                fp = hashlib.sha256(ssl.PEM_cert_to_DER_cert(f.read())).hexdigest()
            for n in ("registry_cert.pem", "central_cert.pem"):
                shutil.copy(cert, os.path.join(self.root, "data", "certs", n))
            conf += f'REGISTRY_PORT="{registry_port}"\nREGISTRY_CERT_SHA256="{fp}"\nCENTRAL_CERT_SHA256="{fp}"\n'
        with open(os.path.join(self.root, "deploy", "lab.local.conf"), "w") as f:
            f.write(conf)
        self.bin = os.path.join(tmp, "bin")
        os.makedirs(self.bin)
        with open(os.path.join(self.bin, "docker"), "w") as f:
            f.write(FAKE_DOCKER)
        os.chmod(os.path.join(self.bin, "docker"), 0o755)
        self.state = os.path.join(tmp, "docker_state.json")
        self.log = os.path.join(tmp, "docker.log")
        self.home = os.path.join(tmp, "home")
        os.makedirs(self.home)
        self.net = dict(NET_OK)
        self.behaviour = {}
        self.stations = {}

    def write_env(self, token):
        p = os.path.join(self.root, ".env")
        with open(p, "w") as f:
            f.write(f"# secretos locales\nWM_WEATHER_TOKEN={token}\nOPENWEATHER_API_KEY=clave-ow-de-prueba\n")
        os.chmod(p, 0o600)

    def env(self, **extra):
        e = dict(os.environ, PATH=self.bin + os.pathsep + os.environ["PATH"], HOME=self.home,
                 FAKE_STATE=self.state, FAKE_DOCKER_LOG=self.log, FAKE_ROOT=self.root,
                 FAKE_CENTRAL_TOKEN=TOKEN_OK, FAKE_NET=json.dumps(self.net),
                 FAKE_BEHAVIOUR=json.dumps(self.behaviour), FAKE_STATIONS=json.dumps(self.stations),
                 MONITOR_AUTH_WAIT="2", WM_W_WAIT="2", OPERATIONAL_WAIT="1")
        for k in ("WM_WEATHER_TOKEN", "OPENWEATHER_API_KEY", "WM_CREDS_DIR", "WM_LAB_STATE_DIR",
                  "WM_RECOVERY_PASSPHRASE", "FAKE_WEATHER_AUTH", "FAKE_IMAGE_ID"):
            e.pop(k, None)
        e.update(extra)
        return e

    def lab(self, *args, stdin="", **extra):
        return subprocess.run(["bash", os.path.join(self.root, "deploy", "lab.sh"), *args], cwd=self.root,
                              env=self.env(**extra), input=stdin, capture_output=True, text=True, timeout=300)

    def containers(self):
        try:
            with open(self.state) as f:
                return json.load(f)
        except FileNotFoundError:
            return {}

    def save(self, st):
        with open(self.state, "w") as f:
            json.dump(st, f)

    def docker_calls(self):
        try:
            with open(self.log) as f:
                return f.read().splitlines()
        except FileNotFoundError:
            return []

    def clear_calls(self):
        open(self.log, "w").close()


def mode(path):
    return stat.S_IMODE(os.stat(path).st_mode)


# ------------------------------------------------------------------------------------------------
# 1-2. Diagnóstico de red (lab_check.py)
# ------------------------------------------------------------------------------------------------
class NetworkDiagnosticsTests(unittest.TestCase):
    def capture(self, fn, *args):
        import io
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = fn(*args)
        return rc, buf.getvalue()

    def closed_port(self):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            return s.getsockname()[1]

    def test_01_classifies_timeout_refused_dns_tls_cert_http(self):
        import urllib.error
        cases = {
            "TIMEOUT": socket.timeout("timed out"),
            "RECHAZADA": ConnectionRefusedError(111, "Connection refused"),
            "DNS": socket.gaierror(-2, "Name or service not known"),
            "CERTIFICADO": ssl.SSLCertVerificationError(1, "certificate verify failed"),
            "TLS": ssl.SSLError(1, "wrong version number"),
            "HTTP": urllib.error.HTTPError("http://x", 503, "Service Unavailable", {}, None),
        }
        for cat, exc in cases.items():
            self.assertEqual(lab_check.classify(exc)[0], cat, exc)
            self.assertEqual(lab_check.classify(urllib.error.URLError(exc))[0] if cat != "HTTP" else cat, cat)
        self.assertIn("portquiz.net", lab_check.classify(socket.timeout())[1])
        self.assertIn("no se debilita TLS", lab_check.classify(cases["CERTIFICADO"])[1])
        # Casos reales: puerto cerrado (RECHAZADA) y TLS contra un servicio que no habla TLS
        port = self.closed_port()
        rc, out = self.capture(lab_check.cmd_check_http, f"http://127.0.0.1:{port}/api/status")
        self.assertEqual(rc, 1); self.assertIn("[RECHAZADA]", out)
        srv = socket.socket(); srv.bind(("127.0.0.1", 0)); srv.listen(1)
        import threading
        def plain():
            c, _ = srv.accept(); c.sendall(b"HTTP/1.0 400 Bad\r\n\r\n" * 4); time.sleep(0.3); c.close()
        threading.Thread(target=plain, daemon=True).start()
        ca = next((c for c in ("/etc/ssl/certs/ca-certificates.crt", ssl.get_default_verify_paths().cafile or "")
                   if c and os.path.isfile(c)), None)
        if ca:
            rc, out = self.capture(lab_check.cmd_check_tls, "127.0.0.1", str(srv.getsockname()[1]), ca)
            self.assertEqual(rc, 1); self.assertIn("[TLS]", out)
        srv.close()
        print("  -> TEST 01 SUPERADO: TIMEOUT, RECHAZADA, DNS, TLS, CERTIFICADO y HTTP se distinguen y explican.")

    def test_02_kafka_timeout_vs_stopped_broker(self):
        rc, out = self.capture(lab_check.cmd_check_kafka, f"127.0.0.1:{self.closed_port()}")
        self.assertEqual(rc, 1); self.assertIn("[RECHAZADA]", out)
        with mock.patch.object(lab_check.socket, "create_connection", side_effect=socket.timeout("timed out")):
            rc, out = self.capture(lab_check.cmd_check_kafka, "16.171.14.87:9092")
        self.assertEqual(rc, 1)
        self.assertIn("[TIMEOUT]", out); self.assertIn("RED bloquee", out)
        print("  -> TEST 02 SUPERADO: Kafka distingue red bloqueada (TIMEOUT) de broker detenido (RECHAZADA).")


# ------------------------------------------------------------------------------------------------
# 3-5, 7. pc1 (WM_W y FO) con docker simulado
# ------------------------------------------------------------------------------------------------
class Pc1DeployTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wm_deploy_")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.L = LabEnv(self.tmp)

    def test_03_counts_saved_in_deploy_without_sudo_and_legacy_read(self):
        L = self.L
        L.write_env(TOKEN_OK)
        os.chmod(os.path.join(L.root, "data"), 0o555)  # como si data/ fuera de root (creada por Docker)
        self.addCleanup(os.chmod, os.path.join(L.root, "data"), 0o755)
        r = L.lab("pc1", "up", "--fo", "3", "--ws", "2")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertNotIn("no se pudo guardar", r.stdout)
        with open(os.path.join(L.root, "deploy", "lab_state.local", "pc1.conf")) as f:
            self.assertEqual(f.read(), "FO_N=3\nWS_N=2\n")
        self.assertFalse(os.path.exists(os.path.join(L.root, "data", "lab_state")), "data/ no se toca")
        # Sin opciones se reutilizan las cantidades guardadas
        r = L.lab("pc1", "up", "--dry-run")
        self.assertIn("Operarios: 3 (FO-01..FO-03)", r.stdout)
        # Formato antiguo (data/lab_state/pc2.conf) sigue leyéndose si no hay estado nuevo
        os.chmod(os.path.join(L.root, "data"), 0o755)
        os.makedirs(os.path.join(L.root, "data", "lab_state"))
        with open(os.path.join(L.root, "data", "lab_state", "pc2.conf"), "w") as f:
            f.write("FO_N=2\nWS_N=4\n")
        r = L.lab("pc2", "up", "--dry-run")
        self.assertIn("Estaciones: 4 (WS-01..WS-04)", r.stdout)
        with open(os.path.join(L.root, ".gitignore") if os.path.exists(os.path.join(L.root, ".gitignore")) else
                  os.path.join(ROOT, ".gitignore")) as f:
            self.assertIn("deploy/lab_state.local/", f.read())
        print("  -> TEST 03 SUPERADO: cantidades en deploy/lab_state.local sin sudo; formato antiguo compatible.")

    def test_04_wrong_token_then_setup_token_and_restart_recreates_only_wm_w(self):
        L = self.L
        L.write_env(TOKEN_BAD)
        # Central actual: el token se comprueba ANTES de arrancar (GET /api/weather/auth, sin efectos)
        r = L.lab("pc1", "up", "--fo", "2", "--ws", "2")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("Token de WM_W (WM_WEATHER_TOKEN) en Central: RECHAZADO", r.stdout)
        self.assertIn("no se arranca nada", r.stdout)
        self.assertEqual(L.containers(), {}, "con un token rechazado no se arranca nada")
        self.assertNotIn(TOKEN_BAD, "\n".join(L.docker_calls()), "el token viaja por stdin, nunca como argumento")
        # Central anterior (sin /api/weather/auth): se detecta por las notificaciones reales de WM_W
        r = L.lab("pc1", "up", "--fo", "2", "--ws", "2", FAKE_WEATHER_AUTH="404")
        self.assertNotEqual(r.returncode, 0, "un WM_W rechazado no es un despliegue correcto")
        self.assertRegex(r.stdout, r"Notificaciones de WM_W aceptadas:\s+0/2 WS \(Central RECHAZA el token")
        self.assertIn("Despliegue INCOMPLETO", r.stdout)
        self.assertNotIn("Todos los componentes están en marcha y conectados", r.stdout)
        fo_before = {n: c["started"] for n, c in L.containers().items() if "_fo" in n}
        self.assertEqual(len(fo_before), 2)

        # setup pc1 --token (sin terminal: WM_WEATHER_TOKEN_NEW). Copia del .env fuera del repositorio.
        with open(os.path.join(L.root, ".env")) as f:
            env_before = f.read()
        bdir = os.path.join(self.tmp, "backups_env")
        r = L.lab("setup", "pc1", "--token", WM_WEATHER_TOKEN_NEW=TOKEN_OK, WM_ENV_BACKUP_DIR=bdir)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        for secret in (TOKEN_OK, TOKEN_BAD):
            self.assertNotIn(secret, r.stdout + r.stderr)
            self.assertNotIn(secret, "\n".join(L.docker_calls()), "el token nunca va en la línea de órdenes")
        backups = os.listdir(bdir)
        self.assertEqual(len(backups), 1)
        self.assertEqual(mode(bdir), 0o700); self.assertEqual(mode(os.path.join(bdir, backups[0])), 0o600)
        with open(os.path.join(bdir, backups[0])) as f:
            self.assertEqual(f.read(), env_before)
        with open(os.path.join(L.root, ".env")) as f:
            env_after = f.read()
        self.assertEqual(env_after, env_before.replace(TOKEN_BAD, TOKEN_OK), "solo cambia WM_WEATHER_TOKEN")
        self.assertEqual(mode(os.path.join(L.root, ".env")), 0o600)
        self.assertIn(hashlib.sha256(TOKEN_OK.encode()).hexdigest()[:12], r.stdout)
        self.assertIn("pc1 restart wm-w", r.stdout)
        self.assertIn("en Central: ACEPTADO", r.stdout, "setup pc1 valida el token nuevo contra Central")

        # restart wm-w: se recrea con el token nuevo; los FO no se tocan
        L.clear_calls()
        r = L.lab("pc1", "restart", "wm-w")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("no coincide con el de .env: se recrea", r.stdout)
        calls = L.docker_calls()
        self.assertTrue(any(c.startswith("rm -f wm_wm_w") for c in calls), calls)
        self.assertFalse([c for c in calls if "_fo0" in c and c.split()[0] in ("stop", "rm", "start", "run")], calls)
        self.assertEqual({n: c["started"] for n, c in L.containers().items() if "_fo" in n}, fo_before)
        self.assertEqual(L.containers()["wm_wm_w"]["env"]["WM_WEATHER_TOKEN"], TOKEN_OK)
        self.assertEqual(L.containers()["wm_wm_w"]["args"][-2:], ["--cities", "ciudades_despliegue.json"])
        self.assertRegex(r.stdout, r"Notificaciones de WM_W aceptadas:\s+2/2 WS")
        self.assertIn("Todos los componentes están en marcha y conectados", r.stdout)

        # Con el mismo token, restart NO recrea (docker stop/start del mismo contenedor)
        L.clear_calls()
        r = L.lab("pc1", "restart", "wm-w")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertFalse(any(c.startswith("rm") for c in L.docker_calls()))
        self.assertIn("reanudado", r.stdout)
        # El mismo token otra vez: setup no modifica nada ni hace copia
        r = L.lab("setup", "pc1", "--token", WM_WEATHER_TOKEN_NEW=TOKEN_OK, WM_ENV_BACKUP_DIR=bdir)
        self.assertIn("es el mismo que ya había", r.stdout)
        self.assertEqual(len(os.listdir(bdir)), 1)
        print("  -> TEST 04 SUPERADO: token rechazado detectado; setup --token seguro; WM_W recreado sin tocar los FO.")

    def test_05_latest_log_message_wins(self):
        L = self.L
        L.write_env(TOKEN_OK)
        self.assertEqual(L.lab("pc1", "up", "--fo", "1", "--ws", "2").returncode, 0)
        st = L.containers()
        # WM_W: un rechazo antiguo seguido de entregas correctas cuenta como correcto ...
        st["wm_wm_w"]["logs"] = ("API_Central RECHAZA las notificaciones de WS-01: revise\n"
                                 "API_Central RECHAZA las notificaciones de WS-02: revise\n"
                                 "Comunicación con API_Central correcta para WS-01 (x).\n"
                                 "Comunicación con API_Central correcta para WS-02 (x).")
        L.save(st)
        r = L.lab("pc1", "status")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertNotIn("último aviso", r.stdout.split("wm_wm_w")[1].split("\n")[0], "aviso antiguo ya superado")
        # ... y una entrega correcta antigua seguida de un fallo de red, no
        st["wm_wm_w"]["logs"] += "\nAviso: API_Central no accesible (http://x) para WS-02. Se reintenta en cada ciclo."
        L.save(st)
        r = L.lab("pc1", "status")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("1 notificadas a Central | SIN entregar: WS-02", r.stdout)
        # Fallos de OpenWeather clasificados: clave incorrecta, red bloqueada y recuperación
        ok_logs = ("Comunicación con API_Central correcta para WS-01 (x).\n"
                   "Comunicación con API_Central correcta para WS-02 (x).")
        cases = [
            ("Imposible acceder al clima de 'Madrid': sin dato válido de OpenWeather (clave de OpenWeather no "
             "válida o ausente (OPENWEATHER_API_KEY), HTTP 401). Central conserva el último estado conocido.",
             "clave de OpenWeather INCORRECTA (HTTP 401)"),
            ("Imposible acceder al clima. Conexión con OpenWeather no disponible (sin dato válido para 'Madrid': "
             "OpenWeather no accesible (sin red o servicio caído)). Central conserva el último estado conocido.",
             "sin acceso a OpenWeather (red de este PC bloqueada"),
        ]
        for line, expected in cases:
            st = L.containers(); st["wm_wm_w"]["logs"] = ok_logs + "\n" + line; L.save(st)
            r = L.lab("pc1", "status")
            self.assertNotEqual(r.returncode, 0, r.stdout)
            self.assertIn("OpenWeather: " + expected, r.stdout)
        st = L.containers(); st["wm_wm_w"]["logs"] = ok_logs + "\n" + cases[1][0] + "\nOpenWeather vuelve a responder para 'Madrid'."
        L.save(st)
        r = L.lab("pc1", "status")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertNotIn("OpenWeather:", r.stdout)
        print("  -> TEST 05 SUPERADO: el estado se calcula con el último mensaje (sin falsos positivos); fallos de "
              "OpenWeather clasificados (clave / red) y recuperación.")

    def test_07_network_down_on_restart_stops_nothing(self):
        L = self.L
        L.write_env(TOKEN_OK)
        self.assertEqual(L.lab("pc1", "up", "--fo", "2", "--ws", "1").returncode, 0)
        before = {n: c["started"] for n, c in L.containers().items()}
        L.net["check-kafka"] = [1, "  Kafka 127.0.0.1:19099: FALLO [TIMEOUT] sin respuesta: lo más probable es que la RED bloquee este puerto"]
        L.clear_calls()
        r = L.lab("pc1", "restart")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("[TIMEOUT]", r.stdout)
        self.assertIn("no se reinicia nada", r.stdout + r.stderr)
        self.assertFalse([c for c in L.docker_calls() if c.split()[0] in ("stop", "rm", "start")], L.docker_calls())
        self.assertEqual({n: c["started"] for n, c in L.containers().items()}, before)
        self.assertTrue(all(c["status"] == "running" for c in L.containers().values()))
        # 'start' de un FO no exige los secretos de WM_W, pero sí la red
        r = L.lab("pc1", "start", "fo01")
        self.assertNotEqual(r.returncode, 0); self.assertIn("no se arranca nada", r.stdout + r.stderr)
        print("  -> TEST 07 SUPERADO: con la red caída, restart/start no detienen ni arrancan nada.")


# ------------------------------------------------------------------------------------------------
# 6, 8. pc2 (estaciones) con WM_Registry real
# ------------------------------------------------------------------------------------------------
class Pc2DeployTests(tlc.RegistryTestBase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wm_deploy2_")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.L = LabEnv(self.tmp, cert=self.cert, registry_port=self.port)
        self.L.write_env(TOKEN_OK)
        for ws in ("WS-03", "WS-05"):
            self.registry.db.unregister_station(ws, admin=True)
        self.valid1 = self.register("WS-01")
        old2 = self.register("WS-02")
        self.renew("WS-02", old2)            # WS-02 se renovó "en otro PC": la de este PC ya no es la vigente
        self.valid4 = self.register("WS-04")
        tlc.put_creds(os.path.join(self.L.root, "data"),
                      {"WS-01": self.valid1, "WS-02": old2, "WS-04": self.valid4}, states=False)
        auth = "[10:00:00] [WM_WS_M] Autenticado en Central (canal TLS) con éxito. Clave simétrica única recibida"
        renewed = ("[09:59:58] [WM_WS_M] Token caducado en WM_Registry. Renovando la credencial automáticamente...\n"
                   "[09:59:59] [WM_WS_M] ¡Credencial renovada en WM_Registry! Credencial obtenida: CRED-****\n")
        eng = "[10:00:01] [WM_WS_E] ID asignado por el Monitor: {}"
        self.L.behaviour = {
            "wm_ws01_m": renewed + auth, "wm_ws03_m": auth, "wm_ws01_e": eng.format("WS-01"), "wm_ws03_e": eng.format("WS-03"),
            # WS-04: Central la rechaza de forma definitiva tras arrancar (p. ej. claves revocadas)
            "wm_ws04_m": "[10:00:00] [WM_WS_M] Central RECHAZÓ la autenticación: claves revocadas. Estación FUERA DE SERVICIO.",
        }

    def test_06_stale_credential_blocks_only_that_station(self):
        L = self.L
        r = L.lab("pc2", "up", "--ws", "4")
        out = r.stdout + r.stderr
        self.assertNotEqual(r.returncode, 0, out)
        names = set(L.containers())
        self.assertTrue({"wm_ws01_m", "wm_ws01_e", "wm_ws03_m", "wm_ws03_e"} <= names, names)
        self.assertNotIn("wm_ws02_m", names, "credencial no vigente: su Monitor no arranca")
        self.assertNotIn("wm_ws02_e", names, "ni su Engine")
        self.assertIn("wm_ws04_m", names)
        self.assertNotIn("wm_ws04_e", names, "rechazo definitivo tras arrancar: su Engine no se arranca")
        self.assertIn("NO vigentes (renovadas después en otro PC): WS-02", out)
        self.assertIn("WS-02: NO se arranca", out)
        self.assertIn("se registrarán al arrancar, como estaciones nuevas): WS-03", out)
        self.assertIn("ws04-m: rechazo definitivo", out)
        self.assertRegex(out, r"Contenedores en marcha:\s+5/8")
        self.assertRegex(out, r"Monitors autenticados en Central:\s+2/4")
        self.assertRegex(out, r"Engines enlazados con su Monitor:\s+2/4")
        self.assertIn("Despliegue INCOMPLETO", out)
        for secret in (self.valid1, self.valid4):
            self.assertNotIn(secret, out)
        # Renovación en esta sesión: el resumen recuerda hacer la copia al terminar
        self.assertIn("Credenciales renovadas en esta sesión: WS-01", out)
        # Un "Autenticado" antiguo no oculta una pérdida de sesión posterior
        st = L.containers()
        st["wm_ws01_m"]["logs"] += "\n[10:05:00] [WM_WS_M] Imposible conectar con WM_Central. Se perdió la conexión al transmitir mensaje."
        L.save(st)
        r = L.lab("pc2", "status", "ws01")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("WS-01 SIN autenticar (aún no o reintentando) | último aviso:", r.stdout)
        # creds status muestra la vigencia real
        r = L.lab("creds", "status", "--ws", "2")
        self.assertIn("WS-01: credencial lista (vigente en WM_Registry)", r.stdout)
        self.assertIn("WS-02: NO VIGENTE", r.stdout)
        print("  -> TEST 06 SUPERADO: WS-02 no vigente no arranca; WS-04 rechazada sin Engine; WS-01/03 sí; resumen separado.")

    def test_08_pc2_stop_offers_backup_without_overwriting(self):
        L = self.L
        tlc.put_creds(os.path.join(L.root, "data"), {"WS-02": self.renew_current("WS-02")}, states=False)
        L.behaviour["wm_ws02_m"] = L.behaviour["wm_ws01_m"]
        L.behaviour["wm_ws02_e"] = "ID asignado por el Monitor: WS-02"
        self.assertEqual(L.lab("pc2", "up", "--ws", "2").returncode, 0)
        # Sin terminal: solo avisa (nunca hace la copia sin contraseña)
        r = L.lab("pc2", "stop")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("Fin de sesión: haga la copia cifrada", r.stdout)
        self.assertFalse(os.path.exists(os.path.join(L.home, "wm_credenciales")))
        # Con terminal: acepta y crea una copia nueva (nunca sobrescribe la anterior)
        L.lab("pc2", "start")
        for i in range(2):
            rc, out = self.tty(L, ["pc2", "stop"], [("[S/n]", ""), ("Contraseña de la copia:", tlc.PASSWORD),
                                                    ("Repita la contraseña:", tlc.PASSWORD)])
            self.assertEqual(rc, 0, out)
            self.assertNotIn(tlc.PASSWORD, out.replace("<<ENVIADO>>", ""))
            self.assertIn("COPIA LISTA PARA SUBIR A GOOGLE DRIVE", out)
            time.sleep(1.1)
        copies = sorted(os.listdir(os.path.join(L.home, "wm_credenciales")))
        self.assertEqual(len(copies), 2, copies)
        print("  -> TEST 08 SUPERADO: 'pc2 stop' ofrece la copia; sin terminal solo avisa; no sobrescribe copias.")

    def test_09_registry_unreachable_is_reported_not_guessed(self):
        data = os.path.join(self.L.root, "data")
        closed = tlc.free_port()
        r = subprocess.run([sys.executable, tlc.CREDS, "status", "--data", data, "--ws", "WS-01,WS-02,WS-03",
                            "--registry", f"https://127.0.0.1:{closed}", "--ca", self.cert],
                           capture_output=True, text=True, timeout=60)
        self.assertEqual(r.stdout.split(), ["WS-01", "SIN_COMPROBAR", "WS-02", "SIN_COMPROBAR", "WS-03", "FALTA_DESCONOCIDO"],
                         r.stdout + r.stderr)
        # Con WM_Registry accesible, la misma consulta distingue vigente, no vigente y libre
        r = subprocess.run([sys.executable, tlc.CREDS, "status", "--data", data, "--ws", "WS-01,WS-02,WS-03",
                            "--registry", self.url, "--ca", self.cert], capture_output=True, text=True, timeout=60)
        self.assertEqual(r.stdout.split(), ["WS-01", "OK", "WS-02", "NO_VIGENTE", "WS-03", "FALTA_LIBRE"], r.stdout)
        print("  -> TEST 09 SUPERADO: Registry inaccesible -> SIN_COMPROBAR (nunca se da por vigente).")

    def renew_current(self, ws):
        return self.register(ws)

    def tty(self, L, args, dialog):
        import pty
        import select
        import warnings
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            pid, fd = pty.fork()
        if pid == 0:
            os.chdir(L.root)
            os.execvpe("bash", ["bash", os.path.join(L.root, "deploy", "lab.sh"), *args], L.env())
        out, pending, deadline = b"", list(dialog), time.time() + 120
        while time.time() < deadline:
            if pending and pending[0][0].encode() in out:
                os.write(fd, pending.pop(0)[1].encode() + b"\r")
                out += b"<<ENVIADO>>"
            r, _, _ = select.select([fd], [], [], 0.2)
            if r:
                try:
                    chunk = os.read(fd, 4096)
                except OSError:
                    break
                if not chunk:
                    break
                out += chunk
        _, status = os.waitpid(pid, 0)
        os.close(fd)
        return os.waitstatus_to_exitcode(status), out.decode("utf-8", "replace")


# ------------------------------------------------------------------------------------------------
# 10-15. PCs efímeros: recuperación con la frase del equipo (WM_Registry real) y estado operativo
# ------------------------------------------------------------------------------------------------
PHRASE = "frase-equipo de prueba laboratorio 2026"


class Pc2RecoveryTests(tlc.RegistryTestBase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.registry.db.set_recovery_passphrase(PHRASE)

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wm_deploy3_")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.registry.recovery_limiter.__init__()
        self.L = LabEnv(self.tmp, cert=self.cert, registry_port=self.port)
        # "Ayer, en otro PC": WS-01..WS-03 registradas y sus tokens ya caducados; este PC está limpio
        self.yesterday = {}
        for ws in ("WS-01", "WS-02", "WS-03"):
            self.yesterday[ws] = self.register(ws)
            with self.registry.db.lock, self.registry.db.conn:
                self.registry.db.conn.execute(
                    "UPDATE registry_stations SET expires_at='2026-01-01T00:00:00', holder='pc-ayer' WHERE id=?", (ws,))
        for ws in ("WS-04", "WS-05", "WS-06"):
            self.registry.db.unregister_station(ws, admin=True)
        auth = "[10:00:00] [WM_WS_M] Autenticado en Central (canal TLS) con éxito. Clave simétrica única recibida"
        eng = "[10:00:01] [WM_WS_E] ID asignado por el Monitor: {}"
        for i in range(1, 7):
            self.L.behaviour[f"wm_ws0{i}_m"] = auth
            self.L.behaviour[f"wm_ws0{i}_e"] = eng.format(f"WS-0{i}")

    def creds_dir(self):
        return os.path.join(self.L.root, "data", "credentials")

    def all_output_has_no_secrets(self, *outs):
        text = "\n".join(outs) + "\n".join(self.L.docker_calls())
        self.assertNotIn(PHRASE, text, "la frase nunca aparece en salidas ni en la línea de órdenes")
        for ws in os.listdir(self.creds_dir()) if os.path.isdir(self.creds_dir()) else []:
            with open(os.path.join(self.creds_dir(), ws)) as f:
                self.assertNotIn(f.read().strip(), text)

    def test_16_containers_from_an_older_image_are_updated(self):
        """Tras 'git pull' + 'setup' (imagen reconstruida), 'up' no debe reanudar contenedores con el código
        anterior: los detenidos se recrean (datos conservados); los que están en marcha no se tocan pero se
        avisa (INCOMPLETO) y 'restart' los actualiza."""
        L = self.L
        self.assertEqual(L.lab("setup", "pc2", WM_RECOVERY_PASSPHRASE=PHRASE).returncode, 0)
        r = L.lab("pc2", "up", "--ws", "2")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual({c["image"] for c in L.containers().values()}, {"sha256:fake"})
        self.assertEqual(L.lab("pc2", "stop", "ws02").returncode, 0)
        NEW = "sha256:nueva"
        # 'up' con la imagen nueva: WS-02 (detenida) se recrea; WS-01 (en marcha) no se toca pero se avisa
        r = L.lab("pc2", "up", "--ws", "2", FAKE_IMAGE_ID=NEW)
        out = r.stdout + r.stderr
        st = L.containers()
        self.assertEqual((st["wm_ws02_m"]["image"], st["wm_ws02_e"]["image"]), (NEW, NEW), out)
        self.assertIn("ws02-m (wm_ws02_m): se creó con una versión anterior del código; se recrea", out)
        self.assertEqual(st["wm_ws01_m"]["image"], "sha256:fake", "en marcha: no se reinicia sin pedirlo")
        self.assertNotEqual(r.returncode, 0, "con código anterior en marcha el despliegue no está completo")
        self.assertIn("ws01-m (wm_ws01_m) ejecuta una versión ANTERIOR del código", out)
        self.assertIn("./deploy/lab.sh pc2 restart ws01-m", out)
        s = L.lab("pc2", "status", FAKE_IMAGE_ID=NEW)
        self.assertNotEqual(s.returncode, 0)
        self.assertIn("CÓDIGO ANTERIOR (actualizar: ./deploy/lab.sh pc2 restart ws01-m)", s.stdout)
        self.assertNotIn("CÓDIGO ANTERIOR (actualizar: ./deploy/lab.sh pc2 restart ws02-m)", s.stdout)
        # 'restart' actualiza WS-01; las credenciales (data/) se conservan
        cred = os.path.join(self.creds_dir(), "WS-01.cred")
        with open(cred) as f:
            before = f.read()
        r = L.lab("pc2", "restart", "ws01", FAKE_IMAGE_ID=NEW)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        st = L.containers()
        self.assertEqual((st["wm_ws01_m"]["image"], st["wm_ws01_e"]["image"]), (NEW, NEW))
        with open(cred) as f:
            self.assertEqual(f.read(), before, "la credencial se conserva al recrear")
        s = L.lab("pc2", "status", FAKE_IMAGE_ID=NEW)
        self.assertEqual(s.returncode, 0, s.stdout)
        self.assertNotIn("CÓDIGO ANTERIOR", s.stdout)
        print("  -> TEST 16 SUPERADO: contenedores de una imagen anterior: detenidos se recrean, en marcha se avisa "
              "y 'restart' los actualiza; datos conservados.")

    def test_10_clean_pc_setup_recovers_then_up_is_operational_and_stop_needs_no_backup(self):
        L = self.L
        r = L.lab("setup", "pc2", WM_RECOVERY_PASSPHRASE=PHRASE)
        out = r.stdout + r.stderr
        self.assertEqual(r.returncode, 0, out)
        for ws in ("WS-01", "WS-02", "WS-03"):
            self.assertIn(f"{ws}: RECUPERADA", out)
            path = os.path.join(self.creds_dir(), f"{ws}.cred")
            self.assertEqual(mode(path), 0o600)
            with open(path) as f:
                cur = f.read()
            self.assertEqual(self.registry.db.check_credential(ws, cur), "VALID")
            self.assertEqual(self.registry.db.check_credential(ws, self.yesterday[ws]), "INVALID")
        self.assertFalse(os.path.exists(os.path.join(self.creds_dir(), "WS-04.cred")), "no crea estaciones")
        with open(os.path.join(L.root, "deploy", "lab_state.local", "holder")) as f:
            holder = f.read().strip()
        self.assertEqual(self.registry.db.list_audit(500)[-1]["holder"], holder)
        r2 = L.lab("pc2", "up", "--ws", "4")
        out2 = r2.stdout + r2.stderr
        self.assertEqual(r2.returncode, 0, out2)
        self.assertRegex(out2, r"Estaciones operativas según Central:\s+4/4")
        self.assertIn("se registrarán al arrancar, como estaciones nuevas): WS-04", out2)
        self.assertIn("Todos los componentes están en marcha y conectados", out2)
        r3 = L.lab("pc2", "stop")
        self.assertEqual(r3.returncode, 0, r3.stdout + r3.stderr)
        self.assertIn("no hace falta copiar credenciales", r3.stdout)
        self.assertFalse(os.path.exists(os.path.join(L.home, "wm_credenciales")))
        # Segundo setup en el mismo PC: no rota nada (ya vigentes)
        epochs = {ws: self.registry.db.get_epoch(ws) for ws in ("WS-01", "WS-02", "WS-03")}
        r4 = L.lab("setup", "pc2", WM_RECOVERY_PASSPHRASE=PHRASE)
        self.assertEqual(r4.returncode, 0, r4.stdout)
        self.assertEqual({ws: self.registry.db.get_epoch(ws) for ws in epochs}, epochs)
        self.all_output_has_no_secrets(out, out2, r3.stdout, r4.stdout)
        print("  -> TEST 10 SUPERADO: PC limpio: setup recupera, up operativo según Central, stop sin copia.")

    def test_11_wrong_phrase_writes_nothing_and_non_tty_needs_phrase(self):
        L = self.L
        r = L.lab("setup", "pc2", WM_RECOVERY_PASSPHRASE="esta no es la frase del equipo")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("Frase de recuperación incorrecta", r.stdout + r.stderr)
        self.assertFalse(os.path.isdir(self.creds_dir()) and os.listdir(self.creds_dir()))
        r = L.lab("recover", "--ws", "3")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("hace falta un terminal", r.stdout + r.stderr)
        print("  -> TEST 11 SUPERADO: frase incorrecta no escribe nada; sin terminal ni frase no se recupera.")

    def test_12_station_in_use_elsewhere_requires_explicit_transfer(self):
        L = self.L
        live = self.register("WS-05")  # token VIGENTE emitido a otro equipo (Monitor en marcha allí)
        r = L.lab("recover", "WS-05", WM_RECOVERY_PASSPHRASE=PHRASE)
        self.assertEqual(r.returncode, 3, r.stdout + r.stderr)
        self.assertIn("EN USO en otro equipo", r.stdout)
        self.assertEqual(self.registry.db.check_credential("WS-05", live), "VALID", "sin confirmar no cambia nada")
        r = L.lab("recover", "WS-05", "--transferir", WM_RECOVERY_PASSPHRASE=PHRASE)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("WS-05: TRANSFERIDA", r.stdout)
        self.assertEqual(self.registry.db.check_credential("WS-05", live), "INVALID")
        print("  -> TEST 12 SUPERADO: identidad en uso: solo se transfiere con confirmación explícita.")

    def test_13_up_offers_recovery_for_registered_station_without_credential(self):
        L = self.L
        r = L.lab("pc2", "up", "--ws", "2", WM_RECOVERY_PASSPHRASE=PHRASE)
        out = r.stdout + r.stderr
        self.assertEqual(r.returncode, 0, out)
        self.assertIn("Se recuperan con la frase de recuperación del equipo", out)
        self.assertTrue({"wm_ws01_m", "wm_ws01_e", "wm_ws02_m", "wm_ws02_e"} <= set(L.containers()))
        # Sin frase (sin terminal): esas estaciones no se arrancan y se indica cómo recuperarlas
        r = L.lab("pc2", "up", "--ws", "3")
        out = r.stdout + r.stderr
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("WS-03: NO se arranca", out)
        self.assertIn("./deploy/lab.sh recover WS-03", out)
        self.assertNotIn("wm_ws03_m", L.containers())
        print("  -> TEST 13 SUPERADO: 'pc2 up' recupera lo que falta o explica cómo hacerlo.")

    def test_14_containers_up_is_not_enough(self):
        L = self.L
        L.stations = {"WS-02": "SIN_ENGINE Engine no conectado al Monitor"}
        r = L.lab("pc2", "up", "--ws", "2", WM_RECOVERY_PASSPHRASE=PHRASE)
        out = r.stdout + r.stderr
        self.assertNotEqual(r.returncode, 0, out)
        self.assertRegex(out, r"Contenedores en marcha:\s+4/4")
        self.assertRegex(out, r"Estaciones operativas según Central:\s+1/2")
        self.assertIn("WS-02 SIN_ENGINE Engine no conectado", out)
        self.assertIn("Despliegue INCOMPLETO", out)
        L.net["check-stations"] = [1, "  API_Central http://x: FALLO [TIMEOUT] sin respuesta"]
        r = L.lab("pc2", "status")
        print("  -> TEST 14 SUPERADO: contenedores 'Up' sin Engine operativo según Central = INCOMPLETO.")

    def test_15_blocked_ports_are_reported_as_network_problem(self):
        L = self.L
        L.net["check-tls"] = [1, "  Central TLS 127.0.0.1:5000: FALLO [TIMEOUT] sin respuesta: lo más probable es que la RED bloquee este puerto"]
        r = L.lab("check", "pc2")
        out = r.stdout + r.stderr
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("[TIMEOUT]", out)
        self.assertIn("la RED de este PC los bloquea", out)
        print("  -> TEST 15 SUPERADO: puertos bloqueados por la red identificados como tales.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
