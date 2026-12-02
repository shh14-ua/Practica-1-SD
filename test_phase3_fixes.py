#!/usr/bin/env python3
"""
test_phase3_fixes.py: correcciones de la fase 3 del ensayo (bloque 9).

  1. Canal cifrado en fallo (clave simétrica desincronizada): Central deniega los riegos en el acto,
     sin cambiar el estado operativo de la WS, lo expone en API_Central y se recupera solo.
  2. Auditoría de INTEGRITY_FAIL: primer error y recuperación siempre; repeticiones limitadas con
     recuento de omitidos.
  3. Consumo de agua por tiempo real: correcto aunque los envíos a Kafka bloqueen el bucle, incluye
     el último tramo y no cuenta tiempo posterior al fin o interrupción del riego.
  4. API_Central independiente del núcleo: 'api off' la detiene sin reinicio automático y sin parar
     los riegos; 'api on' la recupera; una caída inesperada del servidor HTTP se relanza sola.
  5. Consola de Central: un fin de entrada (EOF) o un Ctrl-C no detienen Central; 'q' pide
     confirmación; SIGTERM (docker stop) la detiene de forma ordenada.
"""

import io
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
import signal
import subprocess
import http.server
import urllib.request
from contextlib import redirect_stdout
from unittest.mock import patch

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
for p in (ROOT_DIR, os.path.join(ROOT_DIR, "WM_Central"), os.path.join(ROOT_DIR, "WM_WS")):
    if p not in sys.path:
        sys.path.insert(0, p)

import WM_Central
import WM_WS_E
import WM_WS_M
from common import STATUS_AVAILABLE
from wm_crypto import generate_symmetric_key
from WM_Registry.WM_Registry import WMRegistry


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


class KafkaPatched(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wm_p3_")
        self.sent = []
        self.patches = [
            patch.object(WM_Central, "ensure_topics", lambda *a, **k: None),
            patch.object(WM_Central, "make_producer", lambda *a, **k: "FAKE"),
            patch.object(WM_Central, "send_kafka", lambda prod, topic, msg, **k: self.sent.append((topic, msg)) or True),
        ]
        for p in self.patches:
            p.start()
        self.central = WM_Central.WMCentral(socket_port=0, kafka_bootstrap="fake:9092", web_port=0,
                                            db_path=os.path.join(self.tmp, "central.db"))

    def tearDown(self):
        self.central.running = False
        for p in reversed(self.patches):
            p.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _ready_station(self, ws_id="WS-41"):
        quiet(self.central.register_station, ws_id, "Zona")
        with self.central.lock:
            st = self.central.stations[ws_id]
            st["status"] = STATUS_AVAILABLE
            st["engine_ok"] = True
            self.central.station_keys[ws_id] = generate_symmetric_key()
        return ws_id

    def _audits(self, action, ws_id):
        return [a for a in list(self.central.recent_audits) if a["action"] == action and a.get("entity") == ws_id]


class ChannelErrorTests(KafkaPatched):
    def test_01_denies_immediately_and_keeps_operational_status(self):
        ws = self._ready_station()
        quiet(self.central._channel_integrity_failed, ws, "10.0.0.5")
        (ok, msg), _ = quiet(self.central.request_watering, "FO-01", ws, 5)
        self.assertFalse(ok)
        self.assertIn(f"WS {ws} no disponible", msg)
        self.assertIn("Mensajes no comprensibles", msg)
        self.assertEqual(self.central.stations[ws]["status"], STATUS_AVAILABLE,
                         "El estado operativo no cambia por un fallo del canal cifrado")
        self.assertFalse(self.central.stations[ws].get("pending_start"))
        view = self.central._station_view(self.central.stations[ws])
        self.assertEqual(view["status"], STATUS_AVAILABLE)
        self.assertIsNotNone(view["channel_error"])
        self.assertEqual(view["channel_error"]["count"], 1)

    def test_02_recovers_automatically(self):
        ws = self._ready_station()
        quiet(self.central._channel_integrity_failed, ws, "10.0.0.5")
        quiet(self.central._channel_integrity_restored, ws, "10.0.0.5", "mensajes descifrados correctamente")
        self.assertIsNone(self.central._station_view(self.central.stations[ws])["channel_error"])
        (ok, msg), _ = quiet(self.central.request_watering, "FO-01", ws, 5)
        self.assertTrue(ok, msg)

    def test_03_revocation_closes_channel_episode(self):
        ws = self._ready_station()
        quiet(self.central._channel_integrity_failed, ws, "10.0.0.5")
        quiet(self.central.revoke_station_keys, ws)
        self.assertIsNone(self.central.channel_error(ws))
        self.assertTrue(self.central.stations[ws].get("keys_revoked"))
        self.assertEqual(self._audits("CHANNEL_RESTORED", ws), [], "Una revocación no es una recuperación")


class IntegrityAuditTests(KafkaPatched):
    def test_04_first_error_always_then_throttled_with_count(self):
        ws = self._ready_station()
        for _ in range(10):
            quiet(self.central._channel_integrity_failed, ws, "10.0.0.5")
        fails = self._audits("INTEGRITY_FAIL", ws)
        self.assertEqual(len(fails), 1, "Solo el primer error dentro del intervalo")
        self.assertIn("inicio del fallo", fails[0]["details"])
        self.assertEqual(self.central.channel_error(ws)["count"], 10)
        # Pasado el intervalo, un único recordatorio con el número de omitidos
        with patch.object(WM_Central.WMCentral, "INTEGRITY_AUDIT_INTERVAL", 0.2):
            time.sleep(0.3)
            quiet(self.central._channel_integrity_failed, ws, "10.0.0.5")
        fails = self._audits("INTEGRITY_FAIL", ws)
        self.assertEqual(len(fails), 2)
        self.assertIn("9 mensajes similares omitidos", fails[1]["details"])

    def test_05_restoration_always_audited_with_count_and_new_episode_audited(self):
        ws = self._ready_station()
        for _ in range(4):
            quiet(self.central._channel_integrity_failed, ws, "10.0.0.5")
        quiet(self.central._channel_integrity_restored, ws, "10.0.0.5", "mensajes descifrados correctamente")
        rest = self._audits("CHANNEL_RESTORED", ws)
        self.assertEqual(len(rest), 1)
        self.assertIn("4 tramas rechazadas", rest[0]["details"])
        # Restaurar sin fallo previo no audita nada
        quiet(self.central._channel_integrity_restored, ws, "10.0.0.5", "x")
        self.assertEqual(len(self._audits("CHANNEL_RESTORED", ws)), 1)
        # Un nuevo episodio vuelve a auditar su primer error inmediatamente
        quiet(self.central._channel_integrity_failed, ws, "10.0.0.5")
        self.assertEqual(len(self._audits("INTEGRITY_FAIL", ws)), 2)


class ChannelErrorIntegrationTests(unittest.TestCase):
    """Registry HTTPS, Central TLS y Monitor reales: opción 'x' del Monitor."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wm_p3i_")
        cls.patches = [
            patch.object(WM_Central, "ensure_topics", lambda *a, **kw: None),
            patch.object(WM_Central, "make_producer", lambda *a, **kw: "FAKE"),
            patch.object(WM_Central, "send_kafka", lambda *a, **kw: True),
        ]
        for p in cls.patches:
            p.start()
        cls.reg_port = free_port()
        cls.reg_cert = os.path.join(cls.tmp, "registry_cert.pem")
        cls.registry = WMRegistry(port=cls.reg_port, db_path=os.path.join(cls.tmp, "registry.db"),
                                  cert_file=cls.reg_cert, key_file=os.path.join(cls.tmp, "registry_key.pem"))
        threading.Thread(target=cls.registry.run_server, daemon=True).start()
        cls.central_port = free_port()
        cls.central_cert = os.path.join(cls.tmp, "central_cert.pem")
        cls.central = WM_Central.WMCentral(
            socket_port=cls.central_port, kafka_bootstrap="fake:9092", web_port=0,
            db_path=os.path.join(cls.tmp, "central.db"),
            tls_cert=cls.central_cert, tls_key=os.path.join(cls.tmp, "central_key.pem"))
        cls.central.registry_url = f"https://127.0.0.1:{cls.reg_port}"
        cls.central.registry_ca = cls.reg_cert
        cls.central.registry_db_path = os.path.join(cls.tmp, "no_existe.db")
        threading.Thread(target=cls.central.run_socket_server, daemon=True).start()
        assert wait_until(lambda: port_open(cls.central_port) and port_open(cls.reg_port), 15)

    @classmethod
    def tearDownClass(cls):
        cls.central.running = False
        for p in reversed(cls.patches):
            p.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_06_bad_key_denies_and_audits_once_then_recovers(self):
        mon = WM_WS_M.WSMonitor(
            engine_port=free_port(), central_addr=f"127.0.0.1:{self.central_port}", ws_id="WS-42",
            location="Zona", registry_url=f"https://127.0.0.1:{self.reg_port}", registry_ca=self.reg_cert,
            cred_file=os.path.join(self.tmp, "WS-42.cred"), central_ca=self.central_cert)
        ok, out = quiet(mon.ensure_central_connection)
        self.assertTrue(ok, out)
        with self.central.lock:
            st = self.central.stations["WS-42"]
            st["status"], st["engine_ok"] = STATUS_AVAILABLE, True
        quiet(mon.toggle_bad_key)
        for _ in range(6):  # varios latidos con la clave alterada
            ok, _ = quiet(mon.send_to_central, "PING#WS-42#OK#OK")
            self.assertFalse(ok)
        audits = [a for a in list(self.central.recent_audits) if a.get("entity") == "WS-42"]
        self.assertEqual(sum(a["action"] == "INTEGRITY_FAIL" for a in audits), 1)
        self.assertEqual(self.central.channel_error("WS-42")["count"], 6)
        (ok_req, msg), _ = quiet(self.central.request_watering, "FO-01", "WS-42", 5)
        self.assertFalse(ok_req)
        self.assertIn("no disponible", msg)
        quiet(mon.toggle_bad_key)
        ok, _ = quiet(mon.send_to_central, "PING#WS-42#OK#OK")
        self.assertTrue(ok)
        self.assertIsNone(self.central.channel_error("WS-42"))
        rest = [a for a in list(self.central.recent_audits)
                if a.get("entity") == "WS-42" and a["action"] == "CHANNEL_RESTORED"]
        self.assertEqual(len(rest), 1)
        self.assertIn("6 tramas rechazadas", rest[0]["details"])
        (ok_req, msg), _ = quiet(self.central.request_watering, "FO-01", "WS-42", 5)
        self.assertTrue(ok_req, msg)
        mon._close_central_sock()


FLOW_MIN, FLOW_MAX = 8.5, 11.5  # caudal simulado por el Engine (L/min)


class EngineVolumeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wm_p3e_")
        self.events = []
        self.send_delay = 0.0

        def fake_send(prod, topic, msg, **k):
            if self.send_delay:
                time.sleep(self.send_delay)  # envío bloqueado (p. ej. broker Kafka caído: timeout)
            self.events.append(msg)
            return True
        self.patches = [patch.object(WM_WS_E, "make_producer", lambda *a, **k: "FAKE"),
                        patch.object(WM_WS_E, "send_kafka", fake_send)]
        for p in self.patches:
            p.start()
        self.e = WM_WS_E.WSEngine("fake:9092", "127.0.0.1:1", state_dir=self.tmp)
        self.e.ws_id, self.e.monitor_connected, self.e.central_connected = "WS-43", True, True
        quiet(self.e.handle_monitor_request, f"SET_KEY#{generate_symmetric_key()}")

    def tearDown(self):
        self.e.running = False
        for p in reversed(self.patches):
            p.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _run(self, duration, interrupt_after=None):
        self.summaries = []
        orig = self.e._publish_finished
        self.e._publish_finished = lambda summary, started: self.summaries.append(summary)
        try:
            quiet(self.e.start_watering, "FO-01", duration, "TX-VOL")
            if interrupt_after is not None:
                time.sleep(interrupt_after)
                quiet(self.e.finish_watering, "MANUAL")
            self.assertTrue(wait_until(lambda: bool(self.summaries), duration + 8))
        finally:
            self.e._publish_finished = orig
        return self.summaries[0]

    def test_07_volume_matches_real_time_when_kafka_blocks(self):
        # Cada telemetría tarda 3 s: con el cálculo anterior (caudal/60 por vuelta) un riego de 6 s
        # contaba solo 2 vueltas (~0,33 L); ahora debe corresponder a los 6 s reales.
        self.send_delay = 3.0
        s = self._run(6)
        self.assertEqual(s["dur"], 6)
        self.assertGreaterEqual(s["vol"], round(FLOW_MIN / 60 * 6, 2) - 0.01)
        self.assertLessEqual(s["vol"], round(FLOW_MAX / 60 * 6, 2) + 0.01)

    def test_08_includes_last_second_without_blocking(self):
        s = self._run(3)
        self.assertEqual(s["dur"], 3)
        self.assertGreaterEqual(s["vol"], round(FLOW_MIN / 60 * 3, 2) - 0.01)
        self.assertLessEqual(s["vol"], round(FLOW_MAX / 60 * 3, 2) + 0.01)

    def test_09_interruption_counts_only_until_close(self):
        t0 = time.monotonic()
        s = self._run(20, interrupt_after=2.5)
        real = time.monotonic() - t0
        self.assertLessEqual(s["vol"], round(FLOW_MAX / 60 * real, 2) + 0.01)
        self.assertGreaterEqual(s["vol"], round(FLOW_MIN / 60 * 2.4, 2) - 0.01)
        vol_at_close = self.e.accumulated_vol
        time.sleep(1.5)  # el bucle de telemetría no debe sumar tiempo tras el cierre
        self.assertEqual(self.e.accumulated_vol, vol_at_close)


class ApiCentralIndependenceTests(KafkaPatched):
    def setUp(self):
        super().setUp()
        self.port = free_port()
        self.central.web_port = self.port
        self.sup_patch = patch.object(WM_Central.WMCentral, "API_SUPERVISOR_INTERVAL", 0.2)
        self.sup_patch.start()

    def tearDown(self):
        self.central.running = False
        with self.central._api_lock:
            self.central._api_stopped_by_admin = True
            srv = self.central._web_server
        if srv is not None:
            srv.shutdown()
        thread = self.central._web_thread
        if thread is not None:
            thread.join(timeout=5)
        time.sleep(0.3)  # el supervisor termina su ciclo antes de borrar la BD temporal
        self.sup_patch.stop()
        super().tearDown()

    def _up(self) -> bool:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/api/status", timeout=1) as r:
                return r.status == 200
        except Exception:
            return False

    def _start_supervisor(self):
        threading.Thread(target=lambda: quiet(self.central.run_api_supervisor), daemon=True).start()
        self.assertTrue(wait_until(self._up, 5))

    def _actions(self):
        return [a["action"] for a in list(self.central.recent_audits) if a.get("entity") == "API_CENTRAL"]

    def test_10_api_off_keeps_core_and_is_not_restarted(self):
        self._start_supervisor()
        ws = self._ready_station()
        quiet(self.central.api_stop)
        self.assertFalse(self._up())
        time.sleep(1.0)  # varios ciclos del supervisor: una parada voluntaria no se relanza
        self.assertFalse(self._up())
        self.assertEqual(self.central.api_status(), "DETENIDA (api off)")
        # El núcleo sigue prestando servicio de riego (órdenes por Kafka) sin API_Central
        (ok, msg), _ = quiet(self.central.request_watering, "FO-01", ws, 5)
        self.assertTrue(ok, msg)
        self.assertTrue(any(topic == "ws_commands" for topic, _ in self.sent))
        ok, _ = quiet(self.central.api_start)
        self.assertTrue(ok)
        self.assertTrue(self._up())
        self.assertEqual(self._actions(), ["API_STOPPED", "API_RESTORED"])

    def test_11_unexpected_crash_is_relaunched(self):
        original = http.server.ThreadingHTTPServer.serve_forever
        calls = {"n": 0}

        def crash_once(srv, *a, **k):
            calls["n"] += 1
            if calls["n"] == 2:  # la segunda ejecución falla de forma inesperada
                raise RuntimeError("fallo simulado del hilo HTTP")
            return original(srv, *a, **k)
        with patch.object(http.server.ThreadingHTTPServer, "serve_forever", crash_once):
            self._start_supervisor()
            # Primera ejecución: se detiene el servidor sin 'api off' (como si el hilo terminara solo)
            # para forzar el relanzamiento; la segunda ejecución falla y la tercera debe quedar en marcha
            with self.central._api_lock:
                srv = self.central._web_server
            srv.shutdown()
            self.assertTrue(wait_until(lambda: calls["n"] >= 3 and self._up(), 6))
        # El supervisor audita la restauración en cuanto el servidor vuelve a escuchar
        self.assertTrue(wait_until(lambda: self._actions()[-1:] == ["API_RESTORED"], 5), self._actions())
        actions = self._actions()
        self.assertIn("API_ERROR", actions)
        self.assertEqual(actions.count("API_ERROR"), 1)

    def test_12_socket_failure_is_relaunched(self):
        self._start_supervisor()
        with self.central._api_lock:
            srv = self.central._web_server
        srv.socket.close()  # fallo externo del socket de escucha mientras el servidor atiende
        self.assertTrue(wait_until(lambda: self._up() and self.central._web_server is not srv, 8))
        self.assertEqual(self.central.api_status(), "EN MARCHA")
        self.assertTrue(wait_until(lambda: self._actions()[-1:] == ["API_RESTORED"], 5), self._actions())
        self.assertEqual(self._actions().count("API_ERROR"), 1)


class CentralConsoleTests(KafkaPatched):
    def _run_menu(self, inputs):
        """Ejecuta el menú con una secuencia de entradas (cadenas o excepciones a lanzar)."""
        seq = list(inputs)

        def fake_input(prompt=""):
            if not seq:
                raise AssertionError("el menú siguió leyendo tras agotar las entradas")
            item = seq.pop(0)
            if isinstance(item, BaseException) or (isinstance(item, type) and issubclass(item, BaseException)):
                raise item
            return item
        calls = {"keepalive": 0}
        with patch("builtins.input", fake_input), \
                patch.object(WM_Central.time, "sleep", lambda *_: None), \
                patch.object(self.central, "_keep_alive_without_console",
                             lambda: calls.__setitem__("keepalive", calls["keepalive"] + 1)):
            _, out = quiet(self.central.run_cli_menu)
        return out, calls, seq

    def test_13_eof_keeps_central_running_and_console_reusable(self):
        # EOF (se cierra el cliente de docker attach), nueva conexión con un comando y, por último,
        # EOF repetidos sin pausa: Central sigue en marcha y deja de leer la consola
        out, calls, rest = self._run_menu([EOFError, "api", EOFError, EOFError, EOFError])
        self.assertTrue(self.central.running)
        self.assertFalse(self.central._stopping)
        self.assertIn("Consola desconectada", out)
        self.assertIn("API_Central:", out, "tras el EOF la consola vuelve a aceptar comandos")
        self.assertEqual(calls["keepalive"], 1, "con EOF continuos pasa a modo sin consola (sin bucle)")
        self.assertEqual(rest, [])

    def test_14_ctrl_c_ignored_and_q_requires_confirmation(self):
        with patch.object(self.central, "shutdown") as stop:
            out, calls, _ = self._run_menu([KeyboardInterrupt, "q", "n", "q", "s"])
        self.assertIn("Ctrl-C ignorado", out)
        self.assertIn("WM_Central sigue en marcha.", out)
        stop.assert_called_once()

    def test_15_shutdown_is_ordered_and_idempotent(self):
        quiet(self.central.shutdown, "prueba")
        self.assertFalse(self.central.running)
        self.assertTrue(self.central._api_stopped_by_admin, "el supervisor no debe relanzar API_Central")
        _, out = quiet(self.central.shutdown, "segunda vez")
        self.assertEqual(out, "")


class CentralSigtermTests(unittest.TestCase):
    """Proceso real de Central (Kafka sustituido) sin consola interactiva: SIGTERM lo detiene en orden."""

    def test_16_sigterm_stops_cleanly(self):
        tmp = tempfile.mkdtemp(prefix="wm_p3s_")
        port = free_port()
        script = os.path.join(tmp, "run_central.py")
        with open(script, "w") as f:
            f.write(f"""
import sys
sys.path[:0] = [{ROOT_DIR!r}, {os.path.join(ROOT_DIR, "WM_Central")!r}]
from unittest.mock import patch
import WM_Central
with patch.object(WM_Central, "ensure_topics", lambda *a, **k: None), \\
     patch.object(WM_Central, "make_producer", lambda *a, **k: None), \\
     patch.object(WM_Central, "make_consumer", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("sin kafka"))):
    c = WM_Central.WMCentral(socket_port={free_port()}, kafka_bootstrap="fake:9092", web_port={port},
                             db_path={os.path.join(tmp, "central.db")!r},
                             tls_cert={os.path.join(tmp, "c.pem")!r}, tls_key={os.path.join(tmp, "k.pem")!r})
    c.start()
""")
        env = {**os.environ, "WM_ADMIN_TOKEN": "t-admin", "WM_WEATHER_TOKEN": "t-weather"}
        proc = subprocess.Popen([sys.executable, script], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, env=env, cwd=tmp)
        try:
            self.assertTrue(wait_until(lambda: port_open(port), 20), "Central no arrancó")
            t0 = time.time()
            proc.send_signal(signal.SIGTERM)
            out, _ = proc.communicate(timeout=10)
            self.assertEqual(proc.returncode, 0, out[-500:])
            self.assertLess(time.time() - t0, 5)
            self.assertIn("Deteniendo WM_Central de forma ordenada", out)
            self.assertIn("WM_Central detenido.", out)
        finally:
            if proc.poll() is None:
                proc.kill()
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
