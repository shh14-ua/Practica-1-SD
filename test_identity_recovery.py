#!/usr/bin/env python3
"""
test_identity_recovery.py: recuperación de la identidad de las estaciones en PCs efímeros con la frase de
recuperación del equipo (Release 2, despliegue en el laboratorio).

Componentes reales: WM_Registry (HTTPS), WM_Central (sockets TLS + API_Central HTTP) y WM_WS_M, y el
ayudante deploy/lab_creds.py (orden 'recover'). Kafka sustituido (no interviene en la autenticación).
Nunca se usan servicios de AWS ni credenciales reales.

  01 Migración aditiva de registry.db antiguo: filas, credenciales e IDs intactos.
  02 Verificador scrypt: la frase no se guarda; longitud mínima; cambiarla invalida la anterior; deshabilitar.
  03 Recuperación: no crea estaciones, IN_USE exige transferencia, token caducado no la exige, la credencial
     anterior queda invalidada y la renovación normal (rotación) sigue igual.
  04 Límite de intentos por IP y global.
  05 Alta normal + autenticación normal en Central + renovación por TOKEN_EXPIRED (sin cambios).
  06 PC apagado sin copia: PC nuevo limpio recupera con la frase y se autentica; historial conservado;
     auditoría en Registry y en Central.
  07 Frase incorrecta: rechazo, nada escrito, auditado; intentos repetidos -> bloqueo (429).
  08 Transferencia: sin confirmar -> EN_USO; regando -> REGANDO (no se transfiere); confirmada -> sesión anterior cerrada, Monitor antiguo recibe
     TRANSFERRED y deja de reintentar (sin bucle de expulsiones); el nuevo queda operativo.
  09 Transferencias simultáneas: un solo ganador, una sola credencial válida.
  10 Revocación de claves desde Central + recuperación / opción 'k' (requisito del enunciado intacto).
  11 Registry caído durante la recuperación: error claro, nada modificado; al volver, funciona.
  12 Verificación del token de WM_W sin efectos secundarios (GET /api/weather/auth).
  13 El Monitor antiguo vuelve a servir si se recupera la identidad en su propio equipo (recarga el fichero).
  14 Ningún secreto (frase ni credenciales) aparece en salidas, logs ni auditorías.
"""
import io
import json
import os
import shutil
import socket
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from unittest.mock import patch

ROOT = os.path.dirname(os.path.abspath(__file__))
for p in (ROOT, os.path.join(ROOT, "WM_Central"), os.path.join(ROOT, "WM_WS"), os.path.join(ROOT, "deploy")):
    if p not in sys.path:
        sys.path.insert(0, p)

import WM_Central  # noqa: E402
import WM_WS_M  # noqa: E402
import lab_creds  # noqa: E402
from WM_Registry.WM_Registry import WMRegistry, RegistryDatabase, RecoveryRateLimiter  # noqa: E402

PHRASE = "frase-de-prueba del equipo 2026 rio"
WRONG = "frase incorrecta de un atacante 1"
TTL = 30


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_until(cond, timeout=8.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(0.05)
    return cond()


def port_open(port) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.3):
            return True
    except OSError:
        return False


def quiet(fn, *a, **kw):
    buf = io.StringIO()
    with redirect_stdout(buf):
        res = fn(*a, **kw)
    return res, buf.getvalue()


# ------------------------------------------------------------------------------------------------
# 01-04. Base de datos del Registry (sin red)
# ------------------------------------------------------------------------------------------------
class RegistryRecoveryUnitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wm_idrec_unit_")
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_01_additive_migration_keeps_existing_rows(self):
        path = os.path.join(self.tmp, "old.db")
        with sqlite3.connect(path) as c:  # esquema de la Release 2 anterior (sin epoch/holder/recovery)
            c.execute("CREATE TABLE registry_stations (id TEXT PRIMARY KEY, location TEXT NOT NULL, "
                      "credential TEXT NOT NULL, registered_at TEXT NOT NULL, expires_at TEXT, status TEXT NOT NULL)")
            c.execute("INSERT INTO registry_stations VALUES ('WS-01','Huerta','CRED-WS-01-antigua',"
                      "'2026-11-01T10:00:00','2026-11-01T11:00:00','ACTIVE')")
        db = RegistryDatabase(path)
        self.addCleanup(db.conn.close)
        row = dict(db.conn.execute("SELECT * FROM registry_stations WHERE id='WS-01'").fetchone())
        self.assertEqual(row["credential"], "CRED-WS-01-antigua")
        self.assertEqual(row["registered_at"], "2026-11-01T10:00:00")
        self.assertEqual(row["epoch"], 0)
        self.assertIsNone(row["holder"])
        self.assertFalse(db.recovery_status()["enabled"])
        # Idempotente: abrir de nuevo no cambia nada
        db2 = RegistryDatabase(path)
        self.addCleanup(db2.conn.close)
        self.assertEqual(db2.list_stations()[0]["id"], "WS-01")
        self.assertNotIn("credential", db2.list_stations()[0])
        self.assertNotIn("holder", db2.get_station("WS-01"))
        print("  -> TEST 01 SUPERADO: migración aditiva; filas e historial de registro intactos.")

    def test_02_verifier_only_min_length_change_and_disable(self):
        db = RegistryDatabase(os.path.join(self.tmp, "r.db"))
        self.addCleanup(db.conn.close)
        self.assertIsNone(db.check_passphrase(PHRASE), "sin configurar: no disponible")
        with self.assertRaises(ValueError):
            db.set_recovery_passphrase("corta")
        db.set_recovery_passphrase(PHRASE)
        dump = "\n".join(db.conn.iterdump())
        self.assertNotIn(PHRASE, dump, "la frase nunca se guarda")
        row = db.conn.execute("SELECT kdf, salt, verifier FROM registry_recovery").fetchone()
        self.assertTrue(row["kdf"].startswith("scrypt:"))
        self.assertEqual(len(bytes.fromhex(row["salt"])), 16)
        self.assertTrue(db.check_passphrase(PHRASE))
        self.assertFalse(db.check_passphrase(WRONG))
        # Normalización Unicode: la misma frase compuesta/descompuesta es la misma
        db.set_recovery_passphrase("acción de prueba larga")
        self.assertTrue(db.check_passphrase("acción de prueba larga"))
        self.assertFalse(db.check_passphrase(PHRASE), "cambiarla invalida la anterior")
        db.set_recovery_passphrase(PHRASE)
        self.assertTrue(db.disable_recovery())
        self.assertIsNone(db.check_passphrase(PHRASE))
        events = [e["event"] for e in db.list_audit(20)]
        self.assertEqual(events, ["RECOVERY_PASSPHRASE_SET", "RECOVERY_PASSPHRASE_CHANGED",
                                  "RECOVERY_PASSPHRASE_CHANGED", "RECOVERY_DISABLED"])
        print("  -> TEST 02 SUPERADO: solo verificador scrypt; cambio y deshabilitación auditados.")

    def test_03_recover_rules_and_renewal_unchanged(self):
        db = RegistryDatabase(os.path.join(self.tmp, "r.db"), token_ttl=TTL)
        self.addCleanup(db.conn.close)
        c1 = db.register_station("WS-01", "Huerta")["credential"]
        self.assertEqual(db.recover_station("WS-09", "pcB")["result"], "NOT_REGISTERED", "no crea estaciones")
        self.assertIsNone(db.get_station("WS-09"))
        self.assertEqual(db.recover_station("WS-01", "pcB")["result"], "IN_USE", "token vigente de otro equipo")
        self.assertEqual(db.check_credential("WS-01", c1), "VALID", "IN_USE no modifica nada")
        r = db.recover_station("WS-01", "pcB", transfer=True)
        self.assertEqual((r["result"], r["epoch"]), ("TRANSFERRED", 1))
        self.assertEqual(db.check_credential("WS-01", c1), "INVALID", "la credencial anterior deja de valer")
        self.assertEqual(db.check_credential("WS-01", r["credential"]), "VALID")
        # Mismo equipo: sin confirmación
        r2 = db.recover_station("WS-01", "pcB")
        self.assertEqual((r2["result"], r2["epoch"]), ("RECOVERED", 2))
        # Token caducado (días después): no hace falta confirmar la transferencia
        db.conn.execute("UPDATE registry_stations SET expires_at='2026-01-01T00:00:00' WHERE id='WS-01'")
        r3 = db.recover_station("WS-01", "pcC")
        self.assertEqual(r3["result"], "RECOVERED")
        # Renovación normal intacta: con la credencial vigente rota; con una antigua se rechaza
        ren = db.register_station("WS-01", "Huerta", presented_credential=r3["credential"])
        self.assertTrue(ren["renewed"])
        self.assertEqual(db.get_epoch("WS-01"), 3, "renovar no cambia epoch")
        self.assertTrue(db.register_station("WS-01", "Huerta", presented_credential=r2["credential"]).get("forbidden"))
        self.assertTrue(db.register_station("WS-01", "Huerta").get("forbidden"), "conocer el ID no basta")
        print("  -> TEST 03 SUPERADO: reglas de recuperación/transferencia; renovación y rechazo de antiguas intactos.")

    def test_04_rate_limiter_per_ip_and_global(self):
        lim = RecoveryRateLimiter(window=60, max_per_ip=3, max_global=5)
        for _ in range(2):
            lim.failure("1.1.1.1")
        self.assertEqual(lim.retry_after("1.1.1.1"), 0)
        lim.failure("1.1.1.1")
        self.assertGreater(lim.retry_after("1.1.1.1"), 0)
        self.assertEqual(lim.retry_after("2.2.2.2"), 0, "otra IP no queda bloqueada por la primera")
        lim.failure("2.2.2.2"); lim.failure("3.3.3.3")
        self.assertGreater(lim.retry_after("4.4.4.4"), 0, "bloqueo global ante fuerza bruta distribuida")
        lim2 = RecoveryRateLimiter(window=60, max_per_ip=3, max_global=50)
        lim2.failure("1.1.1.1"); lim2.failure("1.1.1.1"); lim2.success("1.1.1.1")
        lim2.failure("1.1.1.1"); lim2.failure("1.1.1.1")
        self.assertEqual(lim2.retry_after("1.1.1.1"), 0, "un acierto limpia los fallos de esa IP")
        print("  -> TEST 04 SUPERADO: límite de intentos por IP y global.")


# ------------------------------------------------------------------------------------------------
# 05-14. Integración: Registry HTTPS + Central (sockets TLS y API) + Monitores + lab_creds recover
# ------------------------------------------------------------------------------------------------
class IdentityRecoveryIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wm_idrec_")
        cls.patches = [
            patch.object(WM_Central, "ensure_topics", lambda *a, **kw: None),
            patch.object(WM_Central, "make_producer", lambda *a, **kw: "FAKE_PRODUCER"),
            patch.object(WM_Central, "send_kafka", lambda *a, **kw: True),
        ]
        for p in cls.patches:
            p.start()
        cls.reg_logs = []
        cls.reg_port = free_port()
        cls.reg_cert = os.path.join(cls.tmp, "registry_cert.pem")
        cls.reg_db = os.path.join(cls.tmp, "registry.db")
        cls.registry = WMRegistry(port=cls.reg_port, db_path=cls.reg_db, cert_file=cls.reg_cert,
                                  key_file=os.path.join(cls.tmp, "registry_key.pem"), token_ttl=TTL)
        cls.registry.log = cls.reg_logs.append
        threading.Thread(target=cls.registry.run_server, daemon=True).start()
        cls.registry.db.set_recovery_passphrase(PHRASE)

        cls.central_port = free_port()
        cls.api_port = free_port()
        cls.central_cert = os.path.join(cls.tmp, "central_cert.pem")
        cls.central = WM_Central.WMCentral(
            socket_port=cls.central_port, kafka_bootstrap="fake:9092", web_port=cls.api_port,
            db_path=os.path.join(cls.tmp, "central.db"),
            tls_cert=cls.central_cert, tls_key=os.path.join(cls.tmp, "central_key.pem"))
        cls.central.registry_url = f"https://127.0.0.1:{cls.reg_port}"
        cls.central.registry_ca = cls.reg_cert
        cls.central.registry_db_path = os.path.join(cls.tmp, "no_existe.db")  # fuerza la consulta HTTPS
        cls.central_logs = []
        orig_log = cls.central.log
        cls.central.log = lambda msg, *a, **kw: (cls.central_logs.append(msg), quiet(orig_log, msg, *a, **kw))
        threading.Thread(target=cls.central.run_socket_server, daemon=True).start()
        threading.Thread(target=lambda: quiet(cls.central.run_web_server), daemon=True).start()
        assert wait_until(lambda: port_open(cls.central_port) and port_open(cls.reg_port) and port_open(cls.api_port), 15)
        cls.api = f"http://127.0.0.1:{cls.api_port}"
        cls.reg_url = f"https://127.0.0.1:{cls.reg_port}"
        cls.monitors = []

    @classmethod
    def tearDownClass(cls):
        for m in cls.monitors:
            m.running = False
            quiet(m._close_central_sock)
        # Se espera a que Central procese las desconexiones antes de borrar su base de datos
        wait_until(lambda: not cls.central.station_sockets, 5)
        time.sleep(0.3)
        cls.central.running = False
        for p in reversed(cls.patches):
            p.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def setUp(self):
        self.registry.recovery_limiter = RecoveryRateLimiter()

    # -------------------------------------------------------------------------------- utilidades
    def pc(self, name):
        """Árbol de datos de un PC (data/credentials como en el contenedor del Monitor)."""
        d = os.path.join(self.tmp, name)
        os.makedirs(os.path.join(d, "credentials"), exist_ok=True)
        return d

    def monitor(self, ws, data_dir, location="Huerta Norte"):
        m = WM_WS_M.WSMonitor(
            engine_port=free_port(), central_addr=f"127.0.0.1:{self.central_port}", ws_id=ws,
            location=location, registry_url=self.reg_url, registry_ca=self.reg_cert,
            cred_file=os.path.join(data_dir, "credentials", f"{ws}.cred"), central_ca=self.central_cert)
        self.monitors.append(m)
        return m

    def recover(self, data_dir, ws_list, holder, phrase=PHRASE, transfer=False, extra=()):
        argv = ["recover", "--data", data_dir, "--ws", ws_list, "--holder", holder, "--registry", self.reg_url,
                "--ca", self.reg_cert, "--api", self.api, "--machine", *extra]
        if transfer:
            argv.append("--transferir")
        with patch.object(sys, "stdin", io.StringIO(phrase + "\n")):
            rc, out = quiet(lab_creds.main, argv)
        lines = dict(l.split(" ", 1) for l in out.splitlines() if l.startswith("WS-"))
        return rc, out, lines

    def reg_audit(self, ws=None):
        return [e for e in self.registry.db.list_audit(500) if ws is None or e["ws_id"] == ws]

    def central_audits(self, action, ws):
        return [a for a in list(self.central.recent_audits) if a["action"] == action and a.get("entity") == ws]

    def http(self, method, url, body=None, headers=None):
        import ssl
        ctx = ssl.create_default_context(cafile=self.reg_cert) if url.startswith("https") else None
        req = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None,
                                     method=method, headers={"Content-Type": "application/json", **(headers or {})})
        try:
            with urllib.request.urlopen(req, context=ctx, timeout=10) as r:
                return r.status, json.loads(r.read().decode() or "{}")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode() or "{}")

    def expire(self, ws):
        with self.registry.db.lock, self.registry.db.conn:
            self.registry.db.conn.execute("UPDATE registry_stations SET expires_at='2026-01-01T00:00:00' WHERE id=?", (ws,))

    # -------------------------------------------------------------------------------- pruebas
    def test_05_new_station_normal_auth_and_renewal_unchanged(self):
        a = self.pc("pc05")
        mon = self.monitor("WS-50", a)
        ok, out = quiet(mon.ensure_central_connection)
        self.assertTrue(ok, out)
        self.assertIn("Alta completada", out)
        self.assertTrue(self.central_audits("AUTH_SUCCESS", "WS-50"))
        self.assertEqual(self.registry.db.get_epoch("WS-50"), 0)
        # Renovación por token caducado: igual que antes (rotación con la credencial vigente)
        old = mon.credential
        self.expire("WS-50")
        mon._close_central_sock(); mon.symmetric_key = None
        ok, out = quiet(mon.ensure_central_connection)
        self.assertTrue(ok, out)
        self.assertIn("Token caducado", out)
        self.assertNotEqual(mon.credential, old)
        self.assertEqual(self.registry.db.check_credential("WS-50", old), "INVALID")
        self.assertEqual(self.registry.db.get_epoch("WS-50"), 0, "renovar no es recuperar")
        # Una WS no registrada recibe la denegación de Central (requisito del enunciado)
        with socket.create_connection(("127.0.0.1", self.central_port), timeout=5) as raw:
            import ssl
            from common import client_handshake, request_socket
            with ssl.create_default_context(cafile=self.central_cert).wrap_socket(raw, server_hostname="127.0.0.1") as s:
                client_handshake(s)
                resp = request_socket(s, "AUTH#WS-59#CRED-INVENTADA#Zona")
        self.assertIn("INVALID_CREDENTIAL", resp)
        print("  -> TEST 05 SUPERADO: alta, autenticación, renovación y denegación de no registradas intactas.")

    def test_06_pc_off_without_backup_then_clean_pc_recovers(self):
        a = self.pc("pc06_ayer")
        mons = {ws: self.monitor(ws, a) for ws in ("WS-61", "WS-62", "WS-63")}
        for m in mons.values():
            self.assertTrue(quiet(m.ensure_central_connection)[0])
        # Historial de la estación antes del cambio de PC
        self.central._record_watering_history(ws_id="WS-61", op_id="FO-01", start_time="2026-12-08T10:00:00",
                                              end_time="2026-12-08T10:01:00", total_vol=12.5, duration_sec=60,
                                              reason="COMPLETED", transaction_id="tx-idrec-06")
        # "Apagado": los Monitores desaparecen y el PC se borra (sin ninguna copia)
        for m in mons.values():
            m.running = False
            quiet(m._close_central_sock)
        shutil.rmtree(a)
        for ws in mons:
            self.expire(ws)  # al día siguiente los tokens han caducado
        b = self.pc("pc06_hoy")
        rc, out, lines = self.recover(b, "WS-61,WS-62,WS-63,WS-64", "pc-hoy-abc123")
        self.assertEqual(rc, 0, out)
        self.assertEqual(lines, {"WS-61": "RECUPERADA", "WS-62": "RECUPERADA", "WS-63": "RECUPERADA",
                                 "WS-64": "NO_REGISTRADA"})
        self.assertFalse(os.path.exists(os.path.join(b, "credentials", "WS-64.cred")), "no crea estaciones")
        for ws in ("WS-61", "WS-62", "WS-63"):
            path = os.path.join(b, "credentials", f"{ws}.cred")
            self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)
            m = self.monitor(ws, b)
            ok, out2 = quiet(m.ensure_central_connection)
            self.assertTrue(ok, out2)
            self.assertNotIn(m.credential, out + out2)
            self.assertEqual(self.registry.db.get_epoch(ws), 1)
        # Historial y auditoría conservados; eventos de recuperación auditados en Registry y Central
        hist = self.central._get_db().execute("SELECT COUNT(*) FROM watering_history WHERE transaction_id='tx-idrec-06'").fetchone()[0]
        self.assertEqual(hist, 1)
        self.assertTrue(self.central_audits("AUTH_SUCCESS", "WS-61"))
        self.assertTrue(self.central_audits("IDENTITY_TRANSFERRED", "WS-61"))
        self.assertEqual([e["event"] for e in self.reg_audit("WS-61") if e["event"].startswith("IDENTITY")],
                         ["IDENTITY_RECOVERED"])
        self.assertEqual(self.reg_audit("WS-61")[-1]["holder"], "pc-hoy-abc123")
        # Repetir en el mismo PC no rota nada (ya vigentes)
        rc, out, lines = self.recover(b, "WS-61,WS-62", "pc-hoy-abc123")
        self.assertEqual((rc, lines), (0, {"WS-61": "YA_VIGENTE", "WS-62": "YA_VIGENTE"}))
        self.assertEqual(self.registry.db.get_epoch("WS-61"), 1)
        print("  -> TEST 06 SUPERADO: PC apagado sin copia; PC limpio recupera y autentica; historial y auditoría.")

    def test_07_wrong_phrase_rejected_audited_and_throttled(self):
        self.registry.db.register_station("WS-70", "Huerta")
        b = self.pc("pc07")
        rc, out, lines = self.recover(b, "WS-70", "pc07", phrase=WRONG)
        self.assertEqual(rc, 2, out)
        self.assertFalse(os.listdir(os.path.join(b, "credentials")), "nada escrito")
        self.assertEqual(self.registry.db.get_epoch("WS-70"), 0)
        self.assertTrue(any(e["event"] == "RECOVERY_FAILED" for e in self.reg_audit()))
        for _ in range(4):
            self.recover(b, "WS-70", "pc07", phrase=WRONG)
        rc, out, _ = self.recover(b, "WS-70", "pc07", phrase=PHRASE)
        self.assertEqual(rc, 7, "bloqueado aunque ahora la frase sea correcta: " + out)
        self.assertIn("demasiados intentos", out)
        self.assertTrue(any(e["event"] == "RECOVERY_THROTTLED" for e in self.reg_audit()))
        code, res = self.http("POST", self.reg_url + "/api/recover",
                              {"ids": ["WS-70"], "passphrase": PHRASE, "holder": "pc07"})
        self.assertEqual(code, 429)
        self.assertGreater(res["retry_after"], 0)
        for _ in range(5):
            self.http("POST", self.reg_url + "/api/recover", {"ids": ["WS-70"], "passphrase": PHRASE, "holder": "pc07"})
        self.assertEqual(sum(1 for e in self.reg_audit() if e["event"] == "RECOVERY_THROTTLED"), 1,
                         "las peticiones bloqueadas se auditan como máximo una vez por minuto e IP")
        # Datos no válidos se rechazan sin consultar la frase
        self.registry.recovery_limiter = RecoveryRateLimiter()
        for bad in ({"ids": ["WS-7"], "passphrase": PHRASE, "holder": "x"},
                    {"ids": ["WS-70"], "passphrase": PHRASE, "holder": "con espacio"},
                    {"ids": ["WS-70"], "holder": "x"}):
            self.assertEqual(self.http("POST", self.reg_url + "/api/recover", bad)[0], 400)
        print("  -> TEST 07 SUPERADO: frase incorrecta rechazada y auditada; bloqueo tras intentos repetidos.")

    def test_08_transfer_requires_confirmation_and_ends_old_session_without_loop(self):
        a, b = self.pc("pc08_a"), self.pc("pc08_b")
        old = self.monitor("WS-80", a)
        self.assertTrue(quiet(old.ensure_central_connection)[0])
        # Sin confirmación: no se transfiere (Monitor conectado según API_Central)
        rc, out, lines = self.recover(b, "WS-80", "pc08b")
        self.assertEqual((rc, lines), (3, {"WS-80": "EN_USO"}), out)
        self.assertIn("ACTIVA en otro equipo", out)
        self.assertEqual(self.registry.db.check_credential("WS-80", old.credential), "VALID")
        # Con un riego en curso no se transfiere ni con --transferir (el riego no se interrumpe)
        with self.central.lock:
            self.central.stations["WS-80"]["transaction_id"] = "T-PRUEBA-08"
        try:
            rc, out, lines = self.recover(b, "WS-80", "pc08b", transfer=True)
        finally:
            with self.central.lock:
                self.central.stations["WS-80"]["transaction_id"] = None
        self.assertEqual((rc, lines), (3, {"WS-80": "REGANDO"}), out)
        self.assertEqual(self.registry.db.check_credential("WS-80", old.credential), "VALID")
        self.assertIn("WS-80", self.central.station_sockets)
        # Confirmada
        rc, out, lines = self.recover(b, "WS-80", "pc08b", transfer=True)
        self.assertEqual((rc, lines), (0, {"WS-80": "TRANSFERIDA"}), out)
        self.assertEqual([e["event"] for e in self.reg_audit("WS-80") if e["event"].startswith("IDENTITY")],
                         ["IDENTITY_TRANSFERRED"])
        # Central detecta la transferencia (sondeo del Registry) y cierra la sesión anterior aunque el
        # Monitor nuevo aún no se haya autenticado; la clave simétrica anterior se anula
        quiet(self.central.refresh_registry_status)
        self.assertTrue(wait_until(lambda: "WS-80" not in self.central.station_sockets, 5))
        self.assertNotIn("WS-80", self.central.station_keys)
        self.assertTrue(self.central_audits("SESSION_TRANSFERRED", "WS-80"))
        # El Monitor antiguo: TRANSFERRED -> deja de reintentar, sin bucle
        quiet(old._close_central_sock); old.symmetric_key = None
        ok, out = quiet(old.ensure_central_connection)
        self.assertFalse(ok)
        self.assertTrue(old.transferred)
        self.assertIn("TRANSFERIDO", out)
        new = self.monitor("WS-80", b)
        self.assertTrue(quiet(new.ensure_central_connection)[0])
        new_sock = self.central.station_sockets.get("WS-80")
        new_key = self.central.station_keys.get("WS-80")
        failed_before = len(self.central_audits("AUTH_FAILED", "WS-80"))
        for _ in range(10):  # bucle de monitorización del Monitor antiguo
            self.assertFalse(quiet(old.ensure_central_connection)[0])
        self.assertIs(self.central.station_sockets.get("WS-80"), new_sock, "el antiguo no expulsa al nuevo")
        self.assertEqual(self.central.station_keys.get("WS-80"), new_key)
        self.assertEqual(len(self.central_audits("AUTH_FAILED", "WS-80")), failed_before,
                         "el Monitor antiguo ya no intenta autenticarse")
        # Intento manual del antiguo: TRANSFERRED de Central (credencial sustituida), sin tocar al nuevo
        old.transferred = False
        ok, out = quiet(old.ensure_central_connection, manual=True)
        self.assertFalse(ok)
        self.assertIn("TRANSFERIDO", out)
        self.assertIs(self.central.station_sockets.get("WS-80"), new_sock)
        # Y con 'r' (alta) el Registry lo rechaza: su credencial ya no vale
        self.assertFalse(quiet(old.register_in_registry)[0])
        self.assertTrue(quiet(new.send_to_central, "PING#WS-80#OK#OK")[0], "el nuevo sigue operativo")
        print("  -> TEST 08 SUPERADO: transferencia confirmada; sesión antigua cerrada; sin bucle de expulsiones.")

    def test_09_simultaneous_transfers_single_winner(self):
        a = self.pc("pc09_a")
        m = self.monitor("WS-90", a)
        self.assertTrue(quiet(m.ensure_central_connection)[0])
        results, barrier = [], threading.Barrier(4)

        def go(i):
            barrier.wait()
            results.append(self.http("POST", self.reg_url + "/api/recover",
                                     {"ids": ["WS-90"], "passphrase": PHRASE, "holder": f"pc09-{i}",
                                      "transfer_ids": ["WS-90"]}))
        threads = [threading.Thread(target=go, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        creds = [r[1]["results"][0]["credential"] for r in results if r[0] == 200]
        self.assertEqual(len(creds), 4)
        valid = [c for c in creds if self.registry.db.check_credential("WS-90", c) == "VALID"]
        self.assertEqual(len(valid), 1, "una sola credencial vigente tras transferencias simultáneas")
        self.assertEqual(self.registry.db.get_epoch("WS-90"), 4)
        print("  -> TEST 09 SUPERADO: transferencias simultáneas: un único ganador.")

    def test_10_revocation_from_central_still_requires_menu_reauth(self):
        a = self.pc("pc10")
        m = self.monitor("WS-11", a)
        self.assertTrue(quiet(m.ensure_central_connection)[0])
        quiet(self.central.revoke_station_keys, "WS-11")
        self.assertTrue(self.central.stations["WS-11"].get("keys_revoked"))
        ok, _ = quiet(m.send_to_central, "PING#WS-11#OK#OK")
        self.assertFalse(ok)
        self.assertTrue(m.key_revoked)
        self.assertFalse(quiet(m.ensure_central_connection)[0], "sin la opción del menú no se re-autentica")
        quiet(m.reauthenticate)  # opción 'k'
        self.assertTrue(m.symmetric_key)
        self.assertFalse(self.central.stations["WS-11"].get("keys_revoked"))
        self.assertTrue(self.central_audits("KEY_RENEWED", "WS-11"))
        # Revocación y después cambio de PC: la recuperación da una credencial nueva (distinta de la revocada)
        quiet(self.central.revoke_station_keys, "WS-11")
        quiet(m.send_to_central, "PING#WS-11#OK#OK")
        m.running = False
        quiet(m._close_central_sock)
        b = self.pc("pc10_b")
        rc, out, lines = self.recover(b, "WS-11", "pc10b", transfer=True)
        self.assertEqual(rc, 0, out)
        m2 = self.monitor("WS-11", b)
        self.assertTrue(quiet(m2.ensure_central_connection, manual=True)[0])
        self.assertFalse(self.central.stations["WS-11"].get("keys_revoked"))
        print("  -> TEST 10 SUPERADO: 'restaurar claves' y re-autenticación con 'k' intactas; compatible con recuperación.")

    def test_11_registry_down_during_recovery(self):
        self.registry.db.register_station("WS-12", "Huerta")
        closed = free_port()
        b = self.pc("pc11")
        argv = ["recover", "--data", b, "--ws", "WS-12", "--holder", "pc11", "--registry",
                f"https://127.0.0.1:{closed}", "--ca", self.reg_cert, "--machine"]
        with patch.object(sys, "stdin", io.StringIO(PHRASE + "\n")):
            rc, out = quiet(lab_creds.main, argv)
        self.assertEqual(rc, 4, out)
        self.assertIn("no accesible", out)
        self.assertFalse(os.listdir(os.path.join(b, "credentials")))
        self.expire("WS-12")
        rc, out, lines = self.recover(b, "WS-12", "pc11")
        self.assertEqual((rc, lines), (0, {"WS-12": "RECUPERADA"}), out)
        # Recuperación deshabilitada: código propio, sin pedir la frase
        self.registry.db.disable_recovery()
        try:
            os.remove(os.path.join(b, "credentials", "WS-12.cred"))
            rc, out, _ = self.recover(b, "WS-12", "pc11")
            self.assertEqual(rc, 6, out)
        finally:
            self.registry.db.set_recovery_passphrase(PHRASE)
        print("  -> TEST 11 SUPERADO: Registry caído o recuperación deshabilitada: error claro y nada modificado.")

    def test_12_weather_token_check_has_no_side_effects(self):
        url = self.api + "/api/weather/auth"
        with patch.dict(os.environ, {"WM_WEATHER_TOKEN": "token-wm-w-de-prueba-123"}):
            before = (self.central._weather_feed_last, dict(self.central.weather_alerts),
                      {k: v["status"] for k, v in self.central.stations.items()})
            code, res = self.http("GET", url, headers={"X-Weather-Token": "token-wm-w-de-prueba-123"})
            self.assertEqual((code, res.get("valid")), (200, True))
            code, res = self.http("GET", url, headers={"X-Weather-Token": "otro"})
            self.assertEqual((code, res.get("valid")), (401, False))
            after = (self.central._weather_feed_last, dict(self.central.weather_alerts),
                     {k: v["status"] for k, v in self.central.stations.items()})
            self.assertEqual(before, after, "la comprobación no cuenta como dato de WM_W ni cambia estados")
            self.assertTrue([a for a in self.central.recent_audits if a["action"] == "WEATHER_AUTH_CHECK_FAILED"])
            # lab_check (deploy): token por la entrada estándar
            import lab_check
            with patch.object(sys, "stdin", io.StringIO("token-wm-w-de-prueba-123\n")):
                rc, out = quiet(lab_check.cmd_check_weather_token, self.api)
            self.assertEqual(rc, 0, out)
            self.assertNotIn("token-wm-w-de-prueba-123", out)
            with patch.object(sys, "stdin", io.StringIO("token-equivocado\n")):
                rc, out = quiet(lab_check.cmd_check_weather_token, self.api)
            self.assertEqual(rc, 5, out)
            for _ in range(12):
                self.http("GET", url, headers={"X-Weather-Token": "otro"})
            self.assertEqual(self.http("GET", url, headers={"X-Weather-Token": "token-wm-w-de-prueba-123"})[0], 429)
            self.central._weather_auth_fails.clear()
        with patch.dict(os.environ, {"WM_WEATHER_TOKEN": ""}):
            self.assertEqual(self.http("GET", url, headers={"X-Weather-Token": "x"})[0], 503)
        print("  -> TEST 12 SUPERADO: token de WM_W verificable sin efectos secundarios, con límite y auditoría.")

    def test_13_old_monitor_resumes_when_identity_recovered_on_its_own_pc(self):
        a, b = self.pc("pc13_a"), self.pc("pc13_b")
        m = self.monitor("WS-13", a)
        self.assertTrue(quiet(m.ensure_central_connection)[0])
        self.recover(b, "WS-13", "pc13b", transfer=True)
        quiet(self.central.refresh_registry_status)
        quiet(m._close_central_sock); m.symmetric_key = None
        self.assertFalse(quiet(m.ensure_central_connection)[0])
        self.assertTrue(m.transferred)
        rc, out, lines = self.recover(a, "WS-13", "pc13a", transfer=True)
        self.assertEqual(lines, {"WS-13": "TRANSFERIDA"}, out)
        ok, out = quiet(m.ensure_central_connection)
        self.assertTrue(ok, out)
        self.assertIn("Nueva credencial detectada", out)
        self.assertFalse(m.transferred)
        # Un guardado propio fallido no hace volver a la credencial antigua del fichero
        good = m.credential
        m.credential = "CRED-WS-13-en-memoria"   # como si la renovación no se hubiera podido guardar
        self.assertFalse(m._reload_credential_if_changed())
        self.assertEqual(m.credential, "CRED-WS-13-en-memoria")
        m.credential = good
        print("  -> TEST 13 SUPERADO: 'recover' en el propio PC reactiva el Monitor sin reiniciarlo.")

    def test_14_no_secrets_in_outputs_logs_or_audits(self):
        b = self.pc("pc14")
        self.registry.db.register_station("WS-14", "Huerta")
        self.expire("WS-14")
        rc, out, _ = self.recover(b, "WS-14", "pc14")
        self.assertEqual(rc, 0, out)
        with open(os.path.join(b, "credentials", "WS-14.cred")) as f:
            cred = f.read()
        everything = "\n".join([out, *self.reg_logs, *self.central_logs,
                                json.dumps(self.registry.db.list_audit(1000)),
                                json.dumps(list(self.central.recent_audits))])
        self.assertNotIn(PHRASE, everything)
        self.assertNotIn(cred, everything)
        dump = "\n".join(self.registry.db.conn.iterdump())
        self.assertNotIn(PHRASE, dump)
        code, res = self.http("GET", self.reg_url + "/api/stations")
        self.assertNotIn("holder", json.dumps(res))
        self.assertNotIn("credential", json.dumps(res))
        print("  -> TEST 14 SUPERADO: ni la frase ni las credenciales aparecen en salidas, logs ni auditorías.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
