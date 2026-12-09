#!/usr/bin/env python3
"""
Pruebas de la copia cifrada de credenciales de las WS (deploy/lab_creds.py y './deploy/lab.sh creds').
Usan un WM_Registry REAL (HTTPS con certificado temporal) para comprobar qué credencial es la vigente
tras renovaciones, como ocurre al cambiar de PC. Nunca usan Docker ni tocan data/ del repositorio.

Parte 1 - deploy/lab_creds.py (contraseña siempre por la entrada estándar, nunca en argumentos):
  1. Número variable de WS (WS-01, WS-02 y WS-07): copia de todas, restauración en un PC vacío con mismos
     nombres, contenido y permisos 0600; sin credenciales en claro en la copia ni secretos en la salida.
  2. Contraseña errónea o copia alterada: rechazadas sin escribir nada.
  3. backup: una credencial NO vigente (renovada después en otro PC) detiene la copia; --excluir-no-vigentes;
     no registradas excluidas; Registry no accesible; --sin-comprobar; contraseña corta; no sobrescribe.
  4. restore NUNCA sustituye una credencial vigente por una anterior: copia antigua sobre credencial renovada
     -> se conserva la del PC; credencial antigua en el PC -> se sustituye (queda .prev); sin Registry o si
     ninguna es vigente -> se detiene sin modificar nada; --sustituir lo fuerza conservando la anterior.
  5. --solo: las demás WS quedan en reserva, no se pierden en la siguiente copia y se activan al arrancarlas.
  6. status: OK / RESERVA / ACTIVADA / FALTA_REGISTRADA / FALTA_LIBRE / FALTA_DESCONOCIDO.
  7. --en-marcha: no se cambia la credencial de un Monitor en marcha. Rutas manipuladas: rechazadas.

Parte 2 - './deploy/lab.sh creds' en una copia aislada del árbol con un 'docker' simulado:
  8. backup exige Monitores detenidos, guarda fuera del repositorio (nunca dentro) e indica la ruta; la
     contraseña no aparece en la línea de órdenes de docker.
  9. Otro PC: 'creds status --ws 7' detecta las que faltan y ofrece restaurar (con terminal: pregunta el
     fichero, propone el de ~/Descargas y pide la contraseña); WS-03..WS-06 se registrarán como nuevas.
 10. Los ficheros .wmcred y data/ están excluidos de Git.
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
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.abspath(__file__))
CREDS = os.path.join(ROOT, "deploy", "lab_creds.py")
for p in (os.path.join(ROOT, "deploy"), os.path.join(ROOT, "WM_Registry"), ROOT):
    if p not in sys.path:
        sys.path.insert(0, p)
import lab_creds  # noqa: E402
from WM_Registry import WMRegistry  # noqa: E402

PASSWORD = "clase-sd-2026-secreta"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def read_text(path):
    with open(path, encoding="utf-8") as f:
        return f.read()


def mode(path):
    return stat.S_IMODE(os.stat(path).st_mode)


def put_creds(base, creds, sub="credentials", states=True):
    os.makedirs(os.path.join(base, sub), exist_ok=True)
    for ws, value in creds.items():
        p = os.path.join(base, sub, f"{ws}.cred")
        with open(p, "w") as f:
            f.write(value)
        os.chmod(p, 0o600)
        if states:
            os.makedirs(os.path.join(base, "engine_state"), exist_ok=True)
            with open(os.path.join(base, "engine_state", f"{ws}.json"), "w") as f:
                json.dump({"key_id": f"k{ws}", "last_cmd_seq": 7}, f)
    return base


def cred_of(base, ws, sub="credentials"):
    p = os.path.join(base, sub, f"{ws}.cred")
    return read_text(p) if os.path.exists(p) else None


def tree(base):
    out = {}
    for root, _, files in os.walk(base):
        for name in files:
            p = os.path.join(root, name)
            with open(p, "rb") as f:
                out[os.path.relpath(p, base)] = f.read()
    return out


class RegistryTestBase(unittest.TestCase):
    """WM_Registry real por HTTPS con certificado temporal (SAN 127.0.0.1)."""

    @classmethod
    def setUpClass(cls):
        cls.reg_dir = tempfile.mkdtemp(prefix="wm_creds_reg_")
        cls.port = free_port()
        cls.cert = os.path.join(cls.reg_dir, "registry_cert.pem")
        cls.registry = WMRegistry(port=cls.port, db_path=os.path.join(cls.reg_dir, "registry.db"),
                                  cert_file=cls.cert, key_file=os.path.join(cls.reg_dir, "registry_key.pem"))
        cls.registry.log = lambda msg: None
        threading.Thread(target=cls.registry.run_server, daemon=True).start()
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                socket.create_connection(("127.0.0.1", cls.port), timeout=0.5).close()
                break
            except OSError:
                time.sleep(0.05)
        cls.url = f"https://127.0.0.1:{cls.port}"

    @classmethod
    def tearDownClass(cls):
        try:
            cls.registry.httpd.shutdown()
        except Exception:
            pass
        shutil.rmtree(cls.reg_dir, ignore_errors=True)

    def register(self, ws):
        """Alta (si ya existía, baja administrativa y alta) -> credencial vigente."""
        self.registry.db.unregister_station(ws, admin=True)
        return self.registry.db.register_station(ws, "Lab")["credential"]

    def renew(self, ws, current):
        res = self.registry.db.register_station(ws, "Lab", presented_credential=current)
        assert res.get("renewed"), res
        return res["credential"]

    def reg_args(self):
        return ["--registry", self.url, "--ca", self.cert]

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wm_creds_")
        self.out = os.path.join(self.tmp, "drive", "copia.wmcred")
        os.makedirs(os.path.dirname(self.out))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_creds(self, *args, stdin=PASSWORD + "\n", registry=True):
        cmd = [sys.executable, CREDS, *args] + (self.reg_args() if registry else [])
        return subprocess.run(cmd, input=stdin, capture_output=True, text=True, timeout=120)


class LabCredsScriptTests(RegistryTestBase):
    def test_01_variable_ids_roundtrip_names_content_permissions(self):
        creds = {ws: self.register(ws) for ws in ("WS-01", "WS-02", "WS-07")}
        src = put_creds(os.path.join(self.tmp, "pc_a"), creds)
        r = self.run_creds("backup", "--data", src, "--out", self.out)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("3 (WS-01, WS-02, WS-07) credenciales", r.stdout)
        self.assertEqual(mode(self.out), 0o600)
        with open(self.out, "rb") as f:
            blob = f.read()
        for value in creds.values():
            self.assertNotIn(value.encode(), blob, "La copia no contiene credenciales en claro")
            self.assertNotIn(value, r.stdout + r.stderr)
        self.assertNotIn(PASSWORD, r.stdout + r.stderr)

        dst = os.path.join(self.tmp, "pc_b")
        r = self.run_creds("restore", "--file", self.out, "--data", dst)
        self.assertEqual(r.returncode, 0, r.stdout)
        for ws, value in creds.items():
            p = os.path.join(dst, "credentials", f"{ws}.cred")
            self.assertEqual(read_text(p), value)
            self.assertEqual(mode(p), 0o600)
            self.assertEqual(mode(os.path.join(dst, "engine_state", f"{ws}.json")), 0o600)
        for value in list(creds.values()) + [PASSWORD]:
            self.assertNotIn(value, r.stdout + r.stderr)

        v = self.run_creds("verify", "--file", self.out, "--data", dst)
        self.assertEqual(v.returncode, 0, v.stdout)
        self.assertEqual(v.stdout.count("igual a la de este PC; vigente"), 3)

    def test_02_wrong_password_and_tampered_copy(self):
        src = put_creds(os.path.join(self.tmp, "pc_a"), {"WS-01": self.register("WS-01")})
        self.assertEqual(self.run_creds("backup", "--data", src, "--out", self.out).returncode, 0)
        dst = os.path.join(self.tmp, "pc_b")
        r = self.run_creds("restore", "--file", self.out, "--data", dst, stdin="otra-contraseña\n")
        self.assertEqual(r.returncode, 2)
        self.assertFalse(os.path.exists(dst))
        with open(self.out, "rb") as f:
            blob = bytearray(f.read())
        blob[-10] ^= 1
        with open(self.out, "wb") as f:
            f.write(bytes(blob))
        r = self.run_creds("restore", "--file", self.out, "--data", dst)
        self.assertEqual(r.returncode, 2, "Copia alterada: cifrado autenticado")
        self.assertFalse(os.path.exists(dst))

    def test_03_backup_refuses_stale_credentials_and_checks(self):
        old = self.register("WS-03")
        src = put_creds(os.path.join(self.tmp, "pc_a"), {"WS-03": old, "WS-01": self.register("WS-01")})
        self.renew("WS-03", old)  # WS-03 se renovó después en otro PC
        r = self.run_creds("backup", "--data", src, "--out", self.out)
        self.assertEqual(r.returncode, 3, r.stdout)
        self.assertIn("WS-03 de este PC NO son las vigentes", r.stdout)
        self.assertIn("creds restore", r.stdout)
        self.assertFalse(os.path.exists(self.out), "No se guarda una versión antigua")

        r = self.run_creds("backup", "--data", src, "--out", self.out, "--excluir-no-vigentes")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("1 (WS-01) credenciales", r.stdout)
        os.remove(self.out)

        self.registry.db.unregister_station("WS-03", admin=True)  # no registrada: no se incluye
        r = self.run_creds("backup", "--data", src, "--out", self.out)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("No se incluyen (no registradas", r.stdout)
        os.remove(self.out)

        bad = [sys.executable, CREDS, "backup", "--data", src, "--out", self.out,
               "--registry", f"https://127.0.0.1:{free_port()}", "--ca", self.cert]
        r = subprocess.run(bad, input=PASSWORD + "\n", capture_output=True, text=True, timeout=60)
        self.assertEqual(r.returncode, 4, "Registry no accesible: no se crea la copia sin comprobar")
        self.assertFalse(os.path.exists(self.out))
        r = self.run_creds("backup", "--data", src, "--out", self.out, "--sin-comprobar", registry=False)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("AVISO: no se comprueba", r.stdout)

        r = self.run_creds("backup", "--data", src, "--out", self.out)
        self.assertEqual(r.returncode, 1)
        self.assertIn("no se sobrescribe", r.stdout)
        r = self.run_creds("backup", "--data", src, "--out", self.out + "2", stdin="corta\n")
        self.assertEqual(r.returncode, 1)
        self.assertIn("al menos", r.stdout)

    def test_04_restore_never_downgrades_a_valid_credential(self):
        old = self.register("WS-04")
        put_creds(os.path.join(self.tmp, "pc_ayer"), {"WS-04": old})
        self.assertEqual(self.run_creds("backup", "--data", os.path.join(self.tmp, "pc_ayer"),
                                        "--out", self.out).returncode, 0)
        new = self.renew("WS-04", old)  # hoy, en este PC, el Monitor renovó la credencial
        pc = put_creds(os.path.join(self.tmp, "pc_hoy"), {"WS-04": new}, states=False)

        r = self.run_creds("restore", "--file", self.out, "--data", pc)  # copia ANTIGUA
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("la de la copia es ANTERIOR", r.stdout)
        self.assertEqual(cred_of(pc, "WS-04"), new, "Nunca se sustituye la vigente por una anterior")
        self.assertFalse([n for n in os.listdir(os.path.join(pc, "credentials")) if ".prev" in n])

        # Al revés: el PC tiene la antigua y la copia la vigente -> se sustituye y se conserva la anterior
        newer_copy = os.path.join(self.tmp, "drive", "nueva.wmcred")
        self.assertEqual(self.run_creds("backup", "--data", pc, "--out", newer_copy).returncode, 0)
        stale_pc = put_creds(os.path.join(self.tmp, "pc_viejo"), {"WS-04": old}, states=False)
        r = self.run_creds("restore", "--file", newer_copy, "--data", stale_pc)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("ya no era la vigente", r.stdout)
        self.assertEqual(cred_of(stale_pc, "WS-04"), new)
        prev = [n for n in os.listdir(os.path.join(stale_pc, "credentials")) if n.startswith("WS-04.cred.prev-")]
        self.assertEqual(len(prev), 1)

        # Sin Registry no se puede saber cuál es la vigente: se detiene sin modificar nada
        stale_pc2 = put_creds(os.path.join(self.tmp, "pc_viejo2"), {"WS-04": old}, states=False)
        before = tree(stale_pc2)
        r = self.run_creds("restore", "--file", newer_copy, "--data", stale_pc2, registry=False)
        self.assertEqual(r.returncode, 3, r.stdout)
        self.assertIn("no se puede consultar a WM_Registry", r.stdout)
        self.assertIn("--sustituir WS-04", r.stdout)
        self.assertEqual(tree(stale_pc2), before)
        r = self.run_creds("restore", "--file", newer_copy, "--data", stale_pc2, "--sustituir", "WS-04",
                           registry=False)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertEqual(cred_of(stale_pc2, "WS-04"), new)

        # Fichero local vacío (escritura interrumpida): se sustituye incluso sin Registry
        empty_pc = put_creds(os.path.join(self.tmp, "pc_vacio"), {"WS-04": ""}, states=False)
        r = self.run_creds("restore", "--file", newer_copy, "--data", empty_pc, registry=False)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("estaba vacío", r.stdout)
        self.assertEqual(cred_of(empty_pc, "WS-04"), new)

        # Ninguna es la vigente (otra renovación posterior en un tercer PC): se detiene
        self.renew("WS-04", new)
        pc3 = put_creds(os.path.join(self.tmp, "pc3"), {"WS-04": old}, states=False)
        before = tree(pc3)
        r = self.run_creds("restore", "--file", newer_copy, "--data", pc3)
        self.assertEqual(r.returncode, 3, r.stdout)
        self.assertIn("ninguna es la vigente", r.stdout)
        self.assertIn("baja administrativa", r.stdout)
        self.assertEqual(tree(pc3), before)

    def test_05_solo_keeps_others_in_reserve_and_next_backup_includes_them(self):
        creds = {ws: self.register(ws) for ws in ("WS-01", "WS-02", "WS-07")}
        src = put_creds(os.path.join(self.tmp, "pc_a"), creds)
        self.assertEqual(self.run_creds("backup", "--data", src, "--out", self.out).returncode, 0)
        pc = os.path.join(self.tmp, "pc_b")
        r = self.run_creds("restore", "--file", self.out, "--data", pc, "--solo", "WS-01,WS-02")
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertEqual(cred_of(pc, "WS-01"), creds["WS-01"])
        self.assertIsNone(cred_of(pc, "WS-07"), "WS-07 no se activa en esta sesión")
        self.assertEqual(cred_of(pc, "WS-07", "credentials_reserva"), creds["WS-07"], "WS-07 se conserva")
        self.assertIn("en reserva: 1 (WS-07)", r.stdout)

        copy2 = os.path.join(self.tmp, "drive", "fin_sesion.wmcred")
        r = self.run_creds("backup", "--data", pc, "--out", copy2)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("3 (WS-01, WS-02, WS-07) credenciales", r.stdout, "La copia incluye las de reserva")

        r = self.run_creds("status", "--data", pc, "--ws", "WS-07", "--activar-reserva")
        self.assertEqual(r.stdout.strip(), "WS-07 ACTIVADA")
        self.assertEqual(cred_of(pc, "WS-07"), creds["WS-07"])
        self.assertIsNone(cred_of(pc, "WS-07", "credentials_reserva"))

        # Una WS nueva registrada en esta sesión (WS-03, ID libre) entra en la siguiente copia
        new = self.register("WS-03")
        put_creds(pc, {"WS-03": new})
        copy3 = os.path.join(self.tmp, "drive", "con_nueva.wmcred")
        r = self.run_creds("backup", "--data", pc, "--out", copy3)
        self.assertEqual(r.returncode, 0, r.stdout)
        self.assertIn("4 (WS-01, WS-02, WS-03, WS-07) credenciales", r.stdout)
        pc_c = os.path.join(self.tmp, "pc_c")
        self.assertEqual(self.run_creds("restore", "--file", copy3, "--data", pc_c).returncode, 0)
        self.assertEqual(cred_of(pc_c, "WS-03"), new)

    def test_06_status_reports_missing_registered_and_free_ids(self):
        valid = self.register("WS-01")
        self.register("WS-02")
        self.registry.db.unregister_station("WS-03", admin=True)
        pc = put_creds(os.path.join(self.tmp, "pc"), {"WS-01": valid}, states=False)
        put_creds(pc, {"WS-04": "x-cred-04"}, sub="credentials_reserva", states=False)
        r = self.run_creds("status", "--data", pc, "--ws", "WS-01,WS-02,WS-03,WS-04")
        self.assertEqual(r.stdout.split("\n")[:4],
                         ["WS-01 OK", "WS-02 FALTA_REGISTRADA", "WS-03 FALTA_LIBRE", "WS-04 RESERVA"], r.stdout)
        # Vigencia real: una credencial que ya no es la vigente NO cuenta como lista (antes bastaba el fichero)
        self.renew("WS-01", valid)
        r = self.run_creds("status", "--data", pc, "--ws", "WS-01")
        self.assertEqual(r.stdout.strip(), "WS-01 NO_VIGENTE", r.stdout)
        bad = [sys.executable, CREDS, "status", "--data", pc, "--ws", "WS-02",
               "--registry", f"https://127.0.0.1:{free_port()}", "--ca", self.cert]
        r = subprocess.run(bad, capture_output=True, text=True, timeout=60)
        self.assertEqual(r.stdout.strip(), "WS-02 FALTA_DESCONOCIDO")

    def test_07_running_monitors_and_manipulated_bundles(self):
        old = self.register("WS-05")
        put_creds(os.path.join(self.tmp, "pc_a"), {"WS-05": old})
        new = self.renew("WS-05", old)
        put_creds(os.path.join(self.tmp, "pc_b"), {"WS-05": new})
        self.assertEqual(self.run_creds("backup", "--data", os.path.join(self.tmp, "pc_b"),
                                        "--out", self.out).returncode, 0)
        r = self.run_creds("restore", "--file", self.out, "--data", os.path.join(self.tmp, "pc_a"),
                           "--en-marcha", "WS-05")
        self.assertEqual(r.returncode, 1)
        self.assertIn("pc2 stop ws05-m", r.stdout)
        self.assertEqual(cred_of(os.path.join(self.tmp, "pc_a"), "WS-05"), old, "Sin cambios")
        r = self.run_creds("restore", "--file", self.out, "--data", os.path.join(self.tmp, "pc_b"),
                           "--en-marcha", "WS-05")
        self.assertEqual(r.returncode, 0, "Igual a la del Monitor en marcha: nada que cambiar")

        for bad in ("../../etc/passwd", "credentials/../../x.cred", "credentials/WS-01.cred.prev", "otro/WS-01.cred",
                    "credentials_reserva/WS-01.cred"):
            with open(self.out, "wb") as f:
                f.write(lab_creds.encrypt_bundle({bad: b"x", "credentials/WS-01.cred": b"c"}, PASSWORD))
            dst = os.path.join(self.tmp, "pc_x")
            r = self.run_creds("restore", "--file", self.out, "--data", dst)
            self.assertEqual(r.returncode, 1, bad)
            self.assertIn("no permitido", r.stdout)
            self.assertFalse(os.path.exists(dst), bad)
        src = put_creds(os.path.join(self.tmp, "pc_c"), {"WS-01": "a", "WS-12": "b"})
        put_creds(src, {"WS-09": "c"}, sub="credentials_reserva", states=False)
        for extra in ("WS-01.cred.prev-20260101-000000", "WS-02.cred.tmp-1", "notas.txt", "WS-1.cred"):
            with open(os.path.join(src, "credentials", extra), "w") as f:
                f.write("x")
        self.assertEqual(sorted(lab_creds.local_creds(src)), ["WS-01", "WS-09", "WS-12"])


FAKE_DOCKER = r'''#!/usr/bin/env python3
"""docker simulado: ejecuta los ayudantes localmente traduciendo los montajes (-v origen:destino)."""
import os, subprocess, sys
args = sys.argv[1:]
with open(os.environ["FAKE_DOCKER_LOG"], "a") as f:
    f.write(" ".join(args) + "\n")
if not args:
    sys.exit(1)
if args[0] == "info":
    sys.exit(0)
if args[0] == "images":
    print("sha256:fake"); sys.exit(0)
if args[0] == "ps":
    print(os.environ.get("FAKE_RUNNING", "")); sys.exit(0)
if args[0] == "inspect":
    sys.exit(1)
if args[0] != "run":
    sys.exit(0)
i, mounts = 1, []
while i < len(args) and args[i].startswith("-"):
    if args[i] in ("-v", "--network", "--user", "-w", "-e"):
        if args[i] == "-v":
            src, dst = args[i + 1].split(":")[:2]
            mounts.append((dst, src))
        i += 2
    else:
        i += 1
i += 1  # imagen
def host(p):
    for dst, src in sorted(mounts, key=lambda m: -len(m[0])):
        if p == dst or p.startswith(dst + "/"):
            return src + p[len(dst):]
    return p
cmd = [sys.executable if c == "python" else host(c) for c in args[i:]]
sys.exit(subprocess.run(cmd).returncode)
'''


class LabShCredsTests(RegistryTestBase):
    def setUp(self):
        super().setUp()
        self.bin = os.path.join(self.tmp, "bin")
        os.makedirs(self.bin)
        with open(os.path.join(self.bin, "docker"), "w") as f:
            f.write(FAKE_DOCKER)
        os.chmod(os.path.join(self.bin, "docker"), 0o755)
        self.log = os.path.join(self.tmp, "docker.log")
        self.home = os.path.join(self.tmp, "home")
        os.makedirs(os.path.join(self.home, "Descargas"))
        with open(self.cert, encoding="utf-8") as f:
            self.fp = hashlib.sha256(ssl.PEM_cert_to_DER_cert(f.read())).hexdigest()
        self.pc_a, self.pc_b = self._tree("pc_ayer"), self._tree("pc_hoy")

    def _tree(self, name):
        root = os.path.join(self.tmp, name)
        shutil.copytree(os.path.join(ROOT, "deploy"), os.path.join(root, "deploy"),
                        ignore=shutil.ignore_patterns("__pycache__", "*.local.conf", "lab_state.local"))
        with open(os.path.join(root, "deploy", "lab.local.conf"), "w") as f:
            f.write(f'CENTRAL_HOST="127.0.0.1"\nREGISTRY_PORT="{self.port}"\nREGISTRY_CERT_SHA256="{self.fp}"\n')
        os.makedirs(os.path.join(root, "data", "certs"))
        shutil.copy(self.cert, os.path.join(root, "data", "certs", "registry_cert.pem"))
        return root

    def _env(self, running=""):
        env = dict(os.environ, PATH=self.bin + os.pathsep + os.environ["PATH"], FAKE_DOCKER_LOG=self.log,
                   HOME=self.home, FAKE_RUNNING=running)
        env.pop("WM_CREDS_DIR", None)
        return env

    def lab(self, root, *args, stdin=PASSWORD + "\n", running=""):
        cmd = ["bash", os.path.join(root, "deploy", "lab.sh"), "creds", *args]
        return subprocess.run(cmd, cwd=root, env=self._env(running), input=stdin, capture_output=True,
                              text=True, timeout=180)

    def lab_tty(self, root, *args, dialog=()):
        """Ejecuta lab.sh en un pseudo-terminal real: espera cada pregunta (texto) antes de responder,
        como hace una persona. Devuelve (código, salida completa del terminal)."""
        import pty
        import select
        import warnings
        with warnings.catch_warnings():  # el hijo solo hace chdir + exec (sin cerrojos): forkpty es seguro aquí
            warnings.simplefilter("ignore", DeprecationWarning)
            pid, fd = pty.fork()
        if pid == 0:
            os.chdir(root)
            os.execvpe("bash", ["bash", os.path.join(root, "deploy", "lab.sh"), "creds", *args], self._env())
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
        return os.waitstatus_to_exitcode(status), out.decode("utf-8", "replace").replace("\r", "")

    def test_08_backup_requires_stopped_monitors_and_saves_outside_repo(self):
        creds = {ws: self.register(ws) for ws in ("WS-01", "WS-02", "WS-07")}
        put_creds(os.path.join(self.pc_a, "data"), creds)
        drive = os.path.join(self.tmp, "para_drive")
        r = self.lab(self.pc_a, "backup", drive, running="wm_ws01_m")
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("hay Monitores en marcha (WS-01)", r.stdout + r.stderr)
        self.assertFalse(os.path.exists(drive) and os.listdir(drive))

        r = self.lab(self.pc_a, "backup", drive)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        files = os.listdir(drive)
        self.assertEqual(len(files), 1)
        self.assertRegex(files[0], r"^wm_credenciales_\d{8}-\d{6}\.wmcred$")
        self.assertIn("COPIA LISTA PARA SUBIR A GOOGLE DRIVE", r.stdout)
        self.assertIn(os.path.join(drive, files[0]), r.stdout, "Indica la ruta exacta del fichero")
        self.assertEqual(mode(os.path.join(drive, files[0])), 0o600)
        log = read_text(self.log)
        self.assertNotIn(PASSWORD, log, "La contraseña nunca va en la línea de órdenes")
        for value in creds.values():
            self.assertNotIn(value, r.stdout + r.stderr + log)

        r = self.lab(self.pc_a, "backup", os.path.join(self.pc_a, "copias"))
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("dentro del repositorio", r.stdout + r.stderr)

    def test_09_other_pc_status_offers_restore_and_new_ids_register(self):
        creds = {ws: self.register(ws) for ws in ("WS-01", "WS-02", "WS-07")}
        for ws in ("WS-03", "WS-04", "WS-05", "WS-06"):
            self.registry.db.unregister_station(ws, admin=True)
        put_creds(os.path.join(self.pc_a, "data"), creds)
        self.assertEqual(self.lab(self.pc_a, "backup", os.path.join(self.home, "Descargas")).returncode, 0)

        r = self.lab(self.pc_b, "status", "--ws", "7", stdin="")  # sin terminal: solo avisa
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("registradas en WM_Registry pero sin credencial en este PC: WS-01 WS-02 WS-07", r.stdout)
        self.assertIn("como estaciones nuevas): WS-03 WS-04 WS-05 WS-06", r.stdout)
        self.assertIn("creds restore", r.stdout)
        self.assertFalse(os.path.exists(os.path.join(self.pc_b, "data", "credentials")))

        # Con terminal: propone la copia de ~/Descargas (Intro = aceptar) y pide la contraseña (sin eco)
        rc, out = self.lab_tty(self.pc_b, "status", "--ws", "2",
                               dialog=[("n = continuar sin restaurar):", ""), ("Contraseña de la copia:", PASSWORD)])
        self.assertEqual(rc, 0, out)
        self.assertIn("Descargas/wm_credenciales_", out, "Propone la copia descargada")
        self.assertNotIn(PASSWORD, out, "La contraseña no se muestra en el terminal")
        self.assertIn("WS-01: credencial lista", out)
        self.assertIn("en reserva: 1 (WS-07)", out, "WS-07 no se usa hoy, pero se conserva")
        self.assertEqual(cred_of(os.path.join(self.pc_b, "data"), "WS-01"), creds["WS-01"])
        self.assertEqual(cred_of(os.path.join(self.pc_b, "data"), "WS-07", "credentials_reserva"), creds["WS-07"])

        r = self.lab(self.pc_b, "status", "--ws", "7", stdin="")  # ampliar a 7: WS-07 se activa sola
        self.assertIn("activadas desde la reserva local: WS-07", r.stdout)
        self.assertIn("WS-07: credencial lista", r.stdout)
        self.assertIn("WS-03: sin credencial (se registrará al arrancar)", r.stdout)

    def test_10_backups_and_data_are_ignored_by_git(self):
        for path in ("wm_credenciales_20261207-120000.wmcred", "deploy/x.wmcred", "wm_credenciales/a.wmcred",
                     "data/credentials/WS-01.cred", "data/credentials_reserva/WS-07.cred"):
            r = subprocess.run(["git", "check-ignore", "-q", path], cwd=ROOT)
            self.assertEqual(r.returncode, 0, f"{path} debe estar excluido de Git")


if __name__ == "__main__":
    unittest.main(verbosity=2)
