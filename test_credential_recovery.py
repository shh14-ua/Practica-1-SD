#!/usr/bin/env python3
"""
test_credential_recovery.py: tokens caducables, motivos de denegación, revocación y BAD_KEY.

Componentes reales: WM_Registry (HTTPS), WM_Central (sockets TLS) y WM_WS_M. Kafka sustituido
(no interviene en la autenticación). Valida:
  1. WM_Registry clasifica la credencial: VALID, EXPIRED, INVALID, NOT_REGISTERED, INACTIVE.
  2. Token caducado -> TOKEN_EXPIRED -> el Monitor renueva una vez con su credencial y se autentica.
  3. Credencial revocada y además caducada -> REVOKED (prevalece), sin renovación automática;
     solo se recupera con la opción 'k'.
  4. Credencial inválida -> INVALID_CREDENTIAL, sin renovación.
  5. WM_Registry caído -> REGISTRY_UNAVAILABLE ("WM_Registry no responde").
  6. La credencial persistida sobrevive al reinicio del Monitor (volumen Docker) y WM_WS_CRED_DIR se respeta.
  7. Clave simétrica desincronizada -> HEALTH#BAD_KEY al Engine, error visible y recuperación sin
     cambiar la clave automáticamente.
"""

import io
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
for p in (ROOT_DIR, os.path.join(ROOT_DIR, "WM_Central"), os.path.join(ROOT_DIR, "WM_WS")):
    if p not in sys.path:
        sys.path.insert(0, p)

import WM_Central
import WM_WS_E
import WM_WS_M
from WM_Registry.WM_Registry import WMRegistry, RegistryDatabase

TTL = 2  # segundos de validez de los tokens en estas pruebas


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
    """Ejecuta fn capturando su salida por consola. Devuelve (resultado, salida)."""
    buf = io.StringIO()
    with redirect_stdout(buf):
        res = fn(*a, **kw)
    return res, buf.getvalue()


class RegistryClassificationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wm_regcls_")
        # expires_at se guarda con precisión de segundos: con TTL=2 la validez real está entre 1 y 2 s
        self.db = RegistryDatabase(os.path.join(self.tmp, "r.db"), token_ttl=2)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_reasons(self):
        cred = self.db.register_station("WS-71", "Zona")["credential"]
        self.assertEqual(self.db.check_credential("WS-71", cred), "VALID")
        self.assertEqual(self.db.check_credential("WS-71", "CRED-FALSA"), "INVALID")
        self.assertEqual(self.db.check_credential("WS-99", cred), "NOT_REGISTERED")
        time.sleep(2.2)
        self.assertEqual(self.db.check_credential("WS-71", cred), "EXPIRED")
        # Una credencial que no coincide nunca se clasifica como caducada
        self.assertEqual(self.db.check_credential("WS-71", "CRED-FALSA"), "INVALID")
        self.assertFalse(self.db.verify_credential("WS-71", cred))
        # Renovación con la credencial anterior (caducada): regla existente del Registry
        new = self.db.register_station("WS-71", "Zona", presented_credential=cred)
        self.assertTrue(new.get("renewed"))
        self.assertEqual(self.db.check_credential("WS-71", new["credential"]), "VALID")
        self.assertEqual(self.db.check_credential("WS-71", cred), "INVALID")
        self.db.unregister_station("WS-71", admin=True)
        self.assertIn(self.db.check_credential("WS-71", new["credential"]), ("NOT_REGISTERED", "INACTIVE"))


class CredentialRecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wm_credrec_")
        cls.patches = [
            patch.object(WM_Central, "ensure_topics", lambda *a, **kw: None),
            patch.object(WM_Central, "make_producer", lambda *a, **kw: "FAKE_PRODUCER"),
            patch.object(WM_Central, "send_kafka", lambda *a, **kw: True),
        ]
        for p in cls.patches:
            p.start()

        cls.reg_port = free_port()
        cls.reg_cert = os.path.join(cls.tmp, "registry_cert.pem")
        cls.registry = WMRegistry(port=cls.reg_port, db_path=os.path.join(cls.tmp, "registry.db"),
                                  cert_file=cls.reg_cert, key_file=os.path.join(cls.tmp, "registry_key.pem"),
                                  token_ttl=TTL)
        threading.Thread(target=cls.registry.run_server, daemon=True).start()

        cls.central_port = free_port()
        cls.central_cert = os.path.join(cls.tmp, "central_cert.pem")
        cls.central = WM_Central.WMCentral(
            socket_port=cls.central_port, kafka_bootstrap="fake:9092", web_port=0,
            db_path=os.path.join(cls.tmp, "central.db"),
            tls_cert=cls.central_cert, tls_key=os.path.join(cls.tmp, "central_key.pem"))
        cls.central.registry_url = f"https://127.0.0.1:{cls.reg_port}"
        cls.central.registry_ca = cls.reg_cert
        cls.central.registry_db_path = os.path.join(cls.tmp, "no_existe.db")  # fuerza la consulta HTTPS
        threading.Thread(target=cls.central.run_socket_server, daemon=True).start()
        assert wait_until(lambda: port_open(cls.central_port) and port_open(cls.reg_port), 15)

    @classmethod
    def tearDownClass(cls):
        cls.central.running = False
        for p in reversed(cls.patches):
            p.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _monitor(self, ws_id):
        return WM_WS_M.WSMonitor(
            engine_port=free_port(), central_addr=f"127.0.0.1:{self.central_port}", ws_id=ws_id,
            location="Zona", registry_url=f"https://127.0.0.1:{self.reg_port}", registry_ca=self.reg_cert,
            cred_file=os.path.join(self.tmp, f"{ws_id}.cred"), central_ca=self.central_cert)

    def _audits(self, action, ws_id):
        return [a for a in list(self.central.recent_audits)
                if a["action"] == action and a.get("entity") == ws_id]

    def _count_renewals(self, mon):
        calls = []
        orig = mon.register_in_registry

        def wrapped():
            calls.append(1)
            return orig()
        mon.register_in_registry = wrapped
        return calls

    def test_01_expired_token_renews_once_and_authenticates(self):
        mon = self._monitor("WS-72")
        ok, _ = quiet(mon.ensure_central_connection)
        self.assertTrue(ok)
        old_cred = mon.credential
        time.sleep(TTL + 1)
        mon._close_central_sock()
        mon.symmetric_key = None
        renewals = self._count_renewals(mon)
        ok, out = quiet(mon.ensure_central_connection)
        self.assertTrue(ok, out)
        self.assertEqual(len(renewals), 1, "Debe renovarse una sola vez")
        self.assertNotEqual(mon.credential, old_cred)
        self.assertIn("Token caducado", out)
        self.assertTrue(any("TOKEN_EXPIRED" in (a.get("details") or "") for a in self._audits("AUTH_FAILED", "WS-72")))
        # La credencial renovada queda persistida (sobrevive a un reinicio del Monitor)
        self.assertEqual(self._monitor("WS-72").credential, mon.credential)

    def test_02_revoked_and_expired_gets_revoked_and_never_auto_renews(self):
        mon = self._monitor("WS-73")
        ok, _ = quiet(mon.ensure_central_connection)
        self.assertTrue(ok)
        quiet(self.central.revoke_station_keys, "WS-73")
        time.sleep(TTL + 1)
        # Reinicio del Monitor: pierde el estado en memoria (key_revoked) pero conserva la credencial
        mon2 = self._monitor("WS-73")
        self.assertFalse(mon2.key_revoked)
        cred_before = mon2.credential
        renewals = self._count_renewals(mon2)
        for _ in range(3):  # reintentos automáticos del bucle del Monitor
            ok, out = quiet(mon2.ensure_central_connection)
            self.assertFalse(ok)
        self.assertEqual(renewals, [], "Una credencial revocada nunca se renueva automáticamente")
        self.assertEqual(mon2.credential, cred_before)
        self.assertTrue(mon2.key_revoked)
        self.assertTrue(self._audits("REJECTED_REVOKED", "WS-73"))
        self.assertFalse(any("TOKEN_EXPIRED" in (a.get("details") or "") for a in self._audits("AUTH_FAILED", "WS-73")))
        self.assertTrue(self.central.stations["WS-73"].get("keys_revoked"))
        # Recuperación exclusivamente manual con la opción 'k'
        _, out = quiet(mon2.reauthenticate)
        self.assertIn("Re-autenticación exitosa", out)
        self.assertIsNotNone(mon2.symmetric_key)
        self.assertFalse(self.central.stations["WS-73"].get("keys_revoked"))

    def test_03_invalid_credential_is_not_renewed(self):
        mon = self._monitor("WS-74")
        quiet(mon.register_in_registry)
        mon.credential = "CRED-WS-74-FALSA"
        renewals = self._count_renewals(mon)
        ok, out = quiet(mon.ensure_central_connection)
        self.assertFalse(ok)
        self.assertEqual(renewals, [])
        self.assertIn("credencial inválida", out)
        self.assertTrue(any("INVALID_CREDENTIAL" in (a.get("details") or "") for a in self._audits("AUTH_FAILED", "WS-74")))

    def test_04_registry_unavailable(self):
        mon = self._monitor("WS-75")
        quiet(mon.register_in_registry)
        saved = self.central.registry_url
        self.central.registry_url = f"https://127.0.0.1:{free_port()}"  # Registry caído
        try:
            renewals = self._count_renewals(mon)
            ok, out = quiet(mon.ensure_central_connection)
        finally:
            self.central.registry_url = saved
        self.assertFalse(ok)
        self.assertEqual(renewals, [])
        self.assertIn("WM_Registry no responde", out)
        self.assertTrue(any("REGISTRY_UNAVAILABLE" in (a.get("details") or "") for a in self._audits("AUTH_FAILED", "WS-75")))
        ok, _ = quiet(mon.ensure_central_connection)
        self.assertTrue(ok, "Al volver el Registry la WS se autentica sin intervención")

    def test_05_restart_keeps_credential(self):
        mon = self._monitor("WS-76")
        ok, _ = quiet(mon.ensure_central_connection)
        self.assertTrue(ok)
        # Reinicio con la credencial persistida (equivale al volumen data/credentials de Docker)
        mon2 = self._monitor("WS-76")
        self.assertEqual(mon2.credential, mon.credential)
        ok, _ = quiet(mon2.ensure_central_connection)
        self.assertTrue(ok)
        # Sin la credencial persistida el Registry rechaza la nueva alta (motivo del volumen)
        os.remove(os.path.join(self.tmp, "WS-76.cred"))
        mon3 = self._monitor("WS-76")
        ok, out = quiet(mon3.register_in_registry)
        self.assertFalse(ok)
        self.assertIn("RECHAZÓ", out)

    def test_06_bad_key_flag_and_recovery(self):
        mon = self._monitor("WS-77")
        ok, out = quiet(mon.ensure_central_connection)
        self.assertTrue(ok, out)
        self.assertEqual(mon._build_health_cmd(True).split("#")[1], "OK")
        good_key = mon.symmetric_key
        quiet(mon.toggle_bad_key)
        ok, out = quiet(mon.send_to_central, "PING#WS-77#OK#OK")
        self.assertFalse(ok)
        self.assertTrue(mon.channel_bad_key)
        self.assertIn("no comprensibles", out)
        self.assertEqual(mon._build_health_cmd(True).split("#")[1], "BAD_KEY")
        self.assertEqual(mon._build_health_cmd(False).split("#")[1], "NO_CENTRAL")
        quiet(mon.toggle_bad_key)  # la clave vuelve a coincidir (no se renueva automáticamente)
        self.assertEqual(mon.symmetric_key, good_key)
        ok, out = quiet(mon.send_to_central, "PING#WS-77#OK#OK")
        self.assertTrue(ok)
        self.assertFalse(mon.channel_bad_key)
        self.assertIn("restablecida", out)
        self.assertEqual(mon._build_health_cmd(True).split("#")[1], "OK")


class CredDirEnvTests(unittest.TestCase):
    def test_cred_dir_env(self):
        code = ("import sys; sys.path[:0]=[%r, %r]; import WM_WS_M; print(WM_WS_M.DEFAULT_CRED_DIR)"
                % (ROOT_DIR, os.path.join(ROOT_DIR, "WM_WS")))
        out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                             env={**os.environ, "WM_WS_CRED_DIR": "/data/credentials"}, timeout=30)
        self.assertEqual(out.stdout.strip().splitlines()[-1], "/data/credentials", out.stderr)


class EngineBadKeyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wm_eng_badkey_")
        self.patches = [patch.object(WM_WS_E, "make_producer", lambda *a, **k: "FAKE"),
                        patch.object(WM_WS_E, "send_kafka", lambda *a, **k: True)]
        for p in self.patches:
            p.start()
        self.e = WM_WS_E.WSEngine("fake:9092", "127.0.0.1:1", state_dir=self.tmp)
        self.e.ws_id = "WS-78"

    def tearDown(self):
        for p in reversed(self.patches):
            p.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_bad_key_message_and_recovery(self):
        e = self.e
        resp, out = quiet(e.handle_monitor_request, "HEALTH#BAD_KEY")
        self.assertEqual(resp, "OK")
        self.assertIn("Mensajes con WM_Central no comprensibles", out)
        self.assertFalse(e.central_connected)
        _, out = quiet(e.handle_monitor_request, "HEALTH#BAD_KEY")
        self.assertEqual(out.strip(), "", "El error no se repite en cada latido")
        _, out = quiet(e.start_watering, "FO-01", 5)
        self.assertNotEqual(e.state, "WATERING")
        _, out = quiet(e.handle_monitor_request, "HEALTH#OK")
        self.assertIn("restablecida", out)
        self.assertTrue(e.central_connected)
        self.assertFalse(e.central_bad_key)


if __name__ == "__main__":
    unittest.main(verbosity=2)
