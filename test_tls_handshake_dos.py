#!/usr/bin/env python3
"""
Pruebas de resistencia de los servidores TLS ante conexiones que no completan el handshake.

Fallo original (WM_Registry, puerto 5500): el socket de escucha se envolvía con TLS, de modo que
el handshake se negociaba dentro de accept(), en el único hilo del servidor y sin timeout. Una sola
conexión TCP que no enviaba nada (o un ClientHello incompleto) dejaba bloqueado el Registry para
todos los clientes legítimos hasta que el atacante cerraba la conexión.

Se ejecutan con sockets TCP reales, TLS real (OpenSSL) y certificados X.509 temporales:
  1. Reproducción del fallo con el diseño anterior (control: demuestra que la prueba lo detecta).
  2. Registry: conexiones TCP inactivas no impiden que clientes HTTPS legítimos se atiendan.
  3. Registry: ClientHello incompleto, cliente HTTP en claro y basura no bloquean a los demás.
  4. Registry: la conexión que no completa TLS se cierra al vencer el timeout del handshake.
  5. Registry: una conexión TLS establecida sin petición HTTP se cierra por timeout de petición.
  6. Registry: límite de conexiones simultáneas (rechazo inmediato) y liberación de plazas.
  7. Registry: muchos clientes legítimos concurrentes mezclados con conexiones inactivas.
  8. Central (puerto 5000): conexiones inactivas o con TLS incompleto no bloquean a los Monitores,
     y se cierran (con auditoría TLS_FAILED) al vencer el timeout.
"""

import json
import os
import shutil
import socket
import ssl
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
for p in (ROOT_DIR, os.path.join(ROOT_DIR, "WM_Central")):
    if p not in sys.path:
        sys.path.insert(0, p)

import WM_Central
from common import client_handshake
from WM_Registry import WM_Registry as registry_mod
from WM_Registry.WM_Registry import WMRegistry, TLSThreadingHTTPServer, RegistryRequestHandler

# Inicio de un registro TLS Handshake/ClientHello que declara más bytes de los que se envían
PARTIAL_CLIENT_HELLO = b"\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03" + b"\x00" * 10


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_until(cond, timeout=5.0) -> bool:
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


def open_idle(port, payload: bytes = b"") -> socket.socket:
    """Conexión TCP que no completa TLS: no envía nada o solo un fragmento y se queda esperando."""
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    if payload:
        s.sendall(payload)
    return s


def closed_by_peer(sock: socket.socket, timeout: float) -> bool:
    """True si el servidor cierra la conexión (EOF o reset) antes de `timeout` segundos."""
    sock.settimeout(timeout)
    try:
        while True:
            data = sock.recv(4096)
            if not data:
                return True
    except socket.timeout:
        return False
    except OSError:
        return True


class _RegistryHarness:
    """Arranca un WM_Registry real con certificado temporal y limpia al terminar."""

    def __init__(self, tmp, name, **server_overrides):
        self.port = free_port()
        self.cert = os.path.join(tmp, f"{name}_cert.pem")
        self.key = os.path.join(tmp, f"{name}_key.pem")
        self._patches = [patch.object(TLSThreadingHTTPServer, k, v) for k, v in server_overrides.items()]
        for p in self._patches:
            p.start()
        self.registry = WMRegistry(port=self.port, db_path=os.path.join(tmp, f"{name}.db"),
                                   cert_file=self.cert, key_file=self.key)
        self.registry.log = lambda msg: self.logs.append(msg)
        self.logs = []
        threading.Thread(target=self.registry.run_server, daemon=True).start()
        assert wait_until(lambda: getattr(self.registry, "httpd", None) is not None and port_open(self.port), 10), \
            "El Registry no llegó a escuchar"
        self.ctx = ssl.create_default_context(cafile=self.cert)

    def get(self, path="/api/stations", timeout=3.0):
        """Petición HTTPS legítima (valida certificado y nombre). Devuelve (status, json)."""
        with socket.create_connection(("127.0.0.1", self.port), timeout=timeout) as raw:
            with self.ctx.wrap_socket(raw, server_hostname="localhost") as tls:
                tls.sendall(f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode())
                chunks = []
                while True:
                    data = tls.recv(65536)
                    if not data:
                        break
                    chunks.append(data)
        raw_resp = b"".join(chunks)
        head, _, body = raw_resp.partition(b"\r\n\r\n")
        status = int(head.split(b" ", 2)[1])
        return status, json.loads(body.decode("utf-8"))

    def stop(self):
        httpd = getattr(self.registry, "httpd", None)
        if httpd is not None:
            httpd.shutdown()
            httpd.server_close()
        for p in reversed(self._patches):
            p.stop()


class LegacyDesignReproductionTest(unittest.TestCase):
    """Control: con el diseño anterior (TLS en el socket de escucha) una conexión inactiva bloquea."""

    def test_01_legacy_wrapped_listener_blocks_legitimate_clients(self):
        tmp = tempfile.mkdtemp(prefix="wm_tls_legacy_")
        try:
            cert, key = os.path.join(tmp, "c.pem"), os.path.join(tmp, "k.pem")
            registry_mod.ensure_tls_certificate(cert, key, "WM_Registry", ["localhost", "127.0.0.1"])
            port = free_port()
            import http.server
            httpd = http.server.ThreadingHTTPServer(("127.0.0.1", port), RegistryRequestHandler)
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(cert, key)
            httpd.socket = ctx.wrap_socket(httpd.socket, server_side=True)  # diseño anterior
            threading.Thread(target=httpd.serve_forever, daemon=True).start()

            attacker = open_idle(port)  # no envía nada: accept() queda en el handshake
            time.sleep(0.3)
            client_ctx = ssl.create_default_context(cafile=cert)
            blocked = False
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=2) as raw:
                    with client_ctx.wrap_socket(raw, server_hostname="localhost"):
                        pass
            except (socket.timeout, TimeoutError):
                blocked = True
            self.assertTrue(blocked, "El diseño anterior debería bloquear al cliente legítimo")

            attacker.close()  # al cerrar el atacante el servidor anterior se recupera
            httpd.shutdown()
            httpd.server_close()
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class RegistryHandshakeDoSTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wm_tls_dos_")
        # Timeouts reducidos para que la prueba sea rápida (el valor real es 10 s / 30 s)
        cls.reg = _RegistryHarness(cls.tmp, "main", HANDSHAKE_TIMEOUT=1.5, REQUEST_TIMEOUT=2.0)
        cls.reg.registry.db.register_station("WS-DOS", "Zona DoS", admin=True)

    @classmethod
    def tearDownClass(cls):
        cls.reg.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _assert_legit_ok(self, max_seconds=2.0):
        t0 = time.monotonic()
        status, data = self.reg.get()
        elapsed = time.monotonic() - t0
        self.assertEqual(status, 200)
        self.assertIn("WS-DOS", json.dumps(data))
        self.assertLess(elapsed, max_seconds, f"La petición legítima tardó {elapsed:.2f}s")

    def test_02_idle_tcp_connections_do_not_block_legitimate_clients(self):
        idle = [open_idle(self.reg.port) for _ in range(10)]
        try:
            time.sleep(0.2)
            for _ in range(3):
                self._assert_legit_ok()
        finally:
            for s in idle:
                s.close()
        print("  -> TEST 2 SUPERADO: 10 conexiones TCP sin TLS no bloquean las peticiones HTTPS legítimas.")

    def test_03_partial_hello_plaintext_and_garbage_do_not_block(self):
        partial = open_idle(self.reg.port, PARTIAL_CLIENT_HELLO)
        garbage = open_idle(self.reg.port, b"\x00\xffBASURA")
        plain = open_idle(self.reg.port, b"GET /api/stations HTTP/1.1\r\nHost: x\r\n\r\n")
        try:
            self._assert_legit_ok()
            # El cliente en claro nunca recibe datos en claro: se cierra sin respuesta HTTP
            plain.settimeout(3)
            try:
                resp = plain.recv(4096)
            except OSError:
                resp = b""
            self.assertNotIn(b"HTTP/", resp)
            self.assertNotIn(b"WS-DOS", resp)
            self._assert_legit_ok()
        finally:
            for s in (partial, garbage, plain):
                s.close()
        print("  -> TEST 3 SUPERADO: ClientHello incompleto, HTTP en claro y basura no bloquean y no reciben datos.")

    def test_04_connection_that_never_completes_tls_is_closed_after_timeout(self):
        t0 = time.monotonic()
        silent = open_idle(self.reg.port)
        partial = open_idle(self.reg.port, PARTIAL_CLIENT_HELLO)
        try:
            self.assertTrue(closed_by_peer(silent, 5.0), "La conexión sin TLS no se cerró")
            self.assertTrue(closed_by_peer(partial, 5.0), "La conexión con TLS incompleto no se cerró")
            elapsed = time.monotonic() - t0
            self.assertGreaterEqual(elapsed, 1.0, "Se cerró antes del timeout del handshake")
            self.assertLess(elapsed, 5.0)
        finally:
            silent.close()
            partial.close()
        self.assertTrue(wait_until(lambda: any("TLS no negociado" in m for m in self.reg.logs), 2))
        self._assert_legit_ok()
        print(f"  -> TEST 4 SUPERADO: conexiones sin TLS cerradas por timeout ({elapsed:.1f}s) y registradas.")

    def test_05_tls_established_without_request_is_closed_after_request_timeout(self):
        raw = socket.create_connection(("127.0.0.1", self.reg.port), timeout=5)
        tls = self.reg.ctx.wrap_socket(raw, server_hostname="localhost")
        try:
            self._assert_legit_ok()  # el hilo de la conexión ociosa no retiene a los demás
            self.assertTrue(closed_by_peer(tls, 6.0), "La conexión TLS ociosa no se cerró por timeout")
        finally:
            tls.close()
        print("  -> TEST 5 SUPERADO: conexión TLS sin petición HTTP cerrada por timeout de petición.")

    def test_06_many_concurrent_legitimate_clients_with_idle_attackers(self):
        idle = [open_idle(self.reg.port, PARTIAL_CLIENT_HELLO if i % 2 else b"") for i in range(15)]
        try:
            with ThreadPoolExecutor(max_workers=12) as pool:
                results = list(pool.map(lambda _: self.reg.get(timeout=5)[0], range(30)))
            self.assertEqual(results, [200] * 30)
        finally:
            for s in idle:
                s.close()
        print("  -> TEST 6 SUPERADO: 30 peticiones concurrentes atendidas con 15 conexiones atacantes abiertas.")


class RegistryConnectionLimitTests(unittest.TestCase):
    def test_07_connection_limit_rejects_excess_and_releases_slots(self):
        tmp = tempfile.mkdtemp(prefix="wm_tls_limit_")
        reg = _RegistryHarness(tmp, "limit", HANDSHAKE_TIMEOUT=1.5, REQUEST_TIMEOUT=2.0, MAX_CONNECTIONS=4)
        try:
            holders = [open_idle(reg.port) for _ in range(4)]
            time.sleep(0.3)
            extra = open_idle(reg.port)
            t0 = time.monotonic()
            self.assertTrue(closed_by_peer(extra, 1.0), "La conexión que excede el límite no se cerró")
            self.assertLess(time.monotonic() - t0, 1.0, "El rechazo por límite debe ser inmediato")
            extra.close()
            self.assertTrue(any("demasiadas conexiones" in m for m in reg.logs))

            for s in holders:  # al cerrarse (o al vencer su timeout) se liberan las plazas
                s.close()
            self.assertTrue(wait_until(lambda: reg.registry.httpd._slots._value == 4, 3),
                            "Las plazas no se liberaron")
            status, _ = reg.get()
            self.assertEqual(status, 200)

            # Las plazas también se liberan cuando el atacante no cierra y vence el timeout
            holders = [open_idle(reg.port) for _ in range(4)]
            try:
                self.assertTrue(wait_until(lambda: reg.registry.httpd._slots._value == 4, 5),
                                "Las plazas no se liberaron tras el timeout del handshake")
                status, _ = reg.get()
                self.assertEqual(status, 200)
            finally:
                for s in holders:
                    s.close()
        finally:
            reg.stop()
            shutil.rmtree(tmp, ignore_errors=True)
        print("  -> TEST 7 SUPERADO: exceso de conexiones rechazado al instante y plazas liberadas.")

    def test_08_registry_still_refuses_to_start_without_valid_tls(self):
        tmp = tempfile.mkdtemp(prefix="wm_tls_nocert_")
        try:
            port = free_port()
            reg = WMRegistry(port=port, db_path=os.path.join(tmp, "r.db"),
                             cert_file=os.path.join(tmp, "c.pem"), key_file=os.path.join(tmp, "k.pem"))
            reg.log = lambda msg: None
            # El certificado no se puede cargar (p. ej. clave que no corresponde al certificado)
            with patch.object(registry_mod.ssl.SSLContext, "load_cert_chain",
                              side_effect=ssl.SSLError("KEY_VALUES_MISMATCH")):
                with self.assertRaises(RuntimeError) as cm:
                    reg.run_server()
            self.assertIn("HTTPS", str(cm.exception))
            self.assertFalse(port_open(port), "No debe abrirse el puerto sin TLS")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
        print("  -> TEST 8 SUPERADO: sin certificado válido el Registry no abre el puerto (sin HTTP en claro).")


class CentralHandshakeDoSTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wm_tls_dos_central_")
        cls.kafka_patches = [
            patch.object(WM_Central, "ensure_topics", lambda *a, **kw: None),
            patch.object(WM_Central, "make_producer", lambda *a, **kw: "FAKE_PRODUCER"),
            patch.object(WM_Central, "send_kafka", lambda *a, **kw: True),
        ]
        for p in cls.kafka_patches:
            p.start()
        cls.port = free_port()
        cls.cert = os.path.join(cls.tmp, "central_cert.pem")
        cls.central = WM_Central.WMCentral(
            socket_port=cls.port, kafka_bootstrap="fake:9092", web_port=0,
            db_path=os.path.join(cls.tmp, "central.db"),
            tls_cert=cls.cert, tls_key=os.path.join(cls.tmp, "central_key.pem"),
        )
        cls.central.log = lambda msg: None
        threading.Thread(target=cls.central.run_socket_server, daemon=True).start()
        assert wait_until(lambda: port_open(cls.port), 10)
        cls.ctx = ssl.create_default_context(cafile=cls.cert)

    @classmethod
    def tearDownClass(cls):
        cls.central.running = False
        for p in reversed(cls.kafka_patches):
            p.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _legit_monitor_handshake(self):
        """TLS validado + handshake ENQ/ACK del protocolo, como hace un WM_WS_M legítimo."""
        t0 = time.monotonic()
        with socket.create_connection(("127.0.0.1", self.port), timeout=3) as raw:
            with self.ctx.wrap_socket(raw, server_hostname="127.0.0.1") as tls:
                client_handshake(tls)
        return time.monotonic() - t0

    def test_09_central_idle_and_partial_tls_do_not_block_monitors(self):
        idle = [open_idle(self.port, PARTIAL_CLIENT_HELLO if i % 2 else b"") for i in range(10)]
        try:
            time.sleep(0.2)
            for _ in range(3):
                self.assertLess(self._legit_monitor_handshake(), 2.0)
        finally:
            for s in idle:
                s.close()
        print("  -> TEST 9 SUPERADO: Central atiende Monitores legítimos con 10 conexiones sin TLS abiertas.")

    def test_10_central_closes_connections_that_never_complete_tls(self):
        # Sin parches: se mide con el timeout real del handshake de Central (10 s)
        t0 = time.monotonic()
        silent = open_idle(self.port)
        try:
            self.assertTrue(closed_by_peer(silent, 15.0), "Central no cerró la conexión sin TLS")
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 13.0)
        finally:
            silent.close()
        self.assertTrue(wait_until(
            lambda: any(a["action"] == "TLS_FAILED" for a in list(self.central.recent_audits)), 2))
        self.assertLess(self._legit_monitor_handshake(), 2.0)
        print(f"  -> TEST 10 SUPERADO: Central cierra la conexión sin TLS por timeout ({elapsed:.1f}s) y la audita.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
