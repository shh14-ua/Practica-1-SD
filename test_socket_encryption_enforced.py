#!/usr/bin/env python3
"""
Pruebas del criterio «cifrado simétrico de todos los mensajes entre WM_Central y las WS» (Release 2)
en el canal de sockets Monitor <-> Central, y de que esa exigencia no impide recuperar la conexión.

Componentes reales: WM_Registry HTTPS, WM_Central con TLS, WM_WS_M y WM_WS_E (sockets TCP, TLS y
Fernet reales). Solo se sustituye el broker Kafka: los mensajes publicados se capturan en memoria y se
entregan al Engine o a Central tal cual. Certificados, bases de datos y credenciales son temporales.

Comprueba:
  1. Autenticación correcta de una WS (TLS + credencial del Registry) y entrega de la clave.
  2. Rechazo de credenciales inválidas, caducadas y de estaciones no registradas.
  3. Renovación automática del token caducado por el Monitor.
  4. Claves distintas por WS y clave nueva en cada autenticación (la anterior deja de valer).
  5-6. PING, LEAK y FIXED viajan cifrados y las respuestas operativas de Central también.
  7a. Central rechaza y audita los mensajes operativos en claro tras autenticarse, sin cortar la sesión.
  7b. El Monitor rechaza las respuestas operativas en claro y se recupera re-autenticándose solo.
  7c. Las respuestas de control en claro (clave inválida, revocación, no autenticado) se siguen atendiendo.
  8. Detección de una clave simétrica incorrecta y recuperación al restaurarla.
  9. Revocación de claves y recuperación con nueva autenticación desde el menú.
 10. Reconexión tras una caída de Central (instancia nueva sin las claves en memoria).
 11. Órdenes y eventos Kafka cifrados con la clave entregada por TLS.
 12. Órdenes y eventos Kafka repetidos rechazados.
 13. Riego por Kafka cifrado, fuga cifrada durante el riego que lo corta y finalización del riego.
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
from datetime import datetime, timedelta
from unittest.mock import patch

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
for p in (ROOT_DIR, os.path.join(ROOT_DIR, "WM_Central"), os.path.join(ROOT_DIR, "WM_WS")):
    if p not in sys.path:
        sys.path.insert(0, p)

import WM_Central
import WM_WS_M
import WM_WS_E
from wm_crypto import (encrypt_message, decrypt_message, is_encrypted, open_kafka_message,
                       KAFKA_KIND_COMMAND, KAFKA_KIND_EVENT)
from common import (client_handshake, request_socket, TOPIC_COMMANDS, TOPIC_EVENTS,
                    STATUS_AVAILABLE, STATUS_LEAK, STATUS_WATERING, STATUS_OUT_OF_SERVICE)
from WM_Registry.WM_Registry import WMRegistry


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


class ScriptedConsumer:
    """Consumidor Kafka simulado: entrega la lista de mensajes y detiene al Engine."""

    def __init__(self, messages, owner):
        self.messages, self.owner = messages, owner

    def __iter__(self):
        for m in self.messages:
            yield type("Msg", (), {"value": m})()
        self.owner.running = False

    def commit(self):
        pass


class SocketEncryptionEnforcedTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wm_sockenc_")
        cls.kafka_sent = []  # (topic, mensaje) publicados por Central o por el Engine

        def fake_send(_producer, topic, message, *a, **kw):
            cls.kafka_sent.append((topic, message))
            return True

        cls.patches = [
            patch.object(WM_Central, "ensure_topics", lambda *a, **kw: None),
            patch.object(WM_Central, "make_producer", lambda *a, **kw: "FAKE_PRODUCER"),
            patch.object(WM_Central, "send_kafka", fake_send),
            patch.object(WM_WS_E, "make_producer", lambda *a, **kw: "FAKE_PRODUCER"),
            patch.object(WM_WS_E, "send_kafka", fake_send),
        ]
        for p in cls.patches:
            p.start()

        cls.reg_port = free_port()
        cls.reg_cert = os.path.join(cls.tmp, "registry_cert.pem")
        cls.registry = WMRegistry(port=cls.reg_port, db_path=os.path.join(cls.tmp, "registry.db"),
                                  cert_file=cls.reg_cert, key_file=os.path.join(cls.tmp, "registry_key.pem"))
        threading.Thread(target=cls.registry.run_server, daemon=True).start()

        cls.central_cert = os.path.join(cls.tmp, "central_cert.pem")
        cls.central_key = os.path.join(cls.tmp, "central_key.pem")
        cls.central_port, cls.central = cls._start_central(os.path.join(cls.tmp, "central.db"))
        assert wait_until(lambda: os.path.isfile(cls.reg_cert), 10), "El Registry no generó su certificado"
        assert wait_until(lambda: port_open(cls.reg_port), 10)

    @classmethod
    def _start_central(cls, db_path):
        port = free_port()
        central = WM_Central.WMCentral(
            socket_port=port, kafka_bootstrap="fake:9092", web_port=0, db_path=db_path,
            tls_cert=cls.central_cert, tls_key=cls.central_key,
        )
        central.registry_url = f"https://127.0.0.1:{cls.reg_port}"
        central.registry_ca = cls.reg_cert
        central.registry_db_path = os.path.join(cls.tmp, "no_existe.db")  # verificación por HTTPS
        threading.Thread(target=central.run_socket_server, daemon=True).start()
        assert wait_until(lambda: port_open(port), 10), "Central no abrió su puerto TLS"
        return port, central

    @classmethod
    def tearDownClass(cls):
        cls.central.running = False
        for p in reversed(cls.patches):
            p.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    # ------------------------------------------------------------------ utilidades
    def _monitor(self, ws_id, central_port=None):
        return WM_WS_M.WSMonitor(
            engine_port=free_port(), central_addr=f"127.0.0.1:{central_port or self.central_port}",
            ws_id=ws_id, location="Zona cifrado", registry_url=f"https://127.0.0.1:{self.reg_port}",
            registry_ca=self.reg_cert, cred_file=os.path.join(self.tmp, f"{ws_id}.cred"),
            central_ca=self.central_cert,
        )

    def _connected_monitor(self, ws_id):
        mon = self._monitor(ws_id)
        self.assertTrue(mon.ensure_central_connection(), f"{ws_id} no se autenticó")
        # Sin Engine la WS queda en FUGA (NO_ENGINE): un PING con Engine OK la deja DISPONIBLE
        self.assertTrue(mon.send_to_central(f"PING#{ws_id}#OK#OK"))
        self.assertEqual(self.central.stations[ws_id]["status"], STATUS_AVAILABLE)
        return mon

    def _raw_tls(self, port=None):
        raw = socket.create_connection(("127.0.0.1", port or self.central_port), timeout=5.0)
        sock = ssl.create_default_context(cafile=self.central_cert).wrap_socket(raw, server_hostname="127.0.0.1")
        client_handshake(sock)
        sock.settimeout(6.0)
        return sock

    def _register(self, ws_id):
        res = self.registry.db.register_station(ws_id, "Zona cifrado")
        return res["credential"]

    def _raw_authenticated(self, ws_id):
        """Cliente TLS manual autenticado: devuelve (socket, clave simétrica)."""
        cred = self._register(ws_id)
        sock = self._raw_tls()
        resp = request_socket(sock, f"AUTH#{ws_id}#{cred}#Zona cifrado")
        self.assertTrue(resp.startswith("STATUS#OK#"), resp)
        return sock, resp.split("#")[2]

    def _expire_token(self, ws_id):
        past = (datetime.now() - timedelta(minutes=5)).isoformat(timespec="seconds")
        with self.registry.db.lock:
            self.registry.db.conn.execute("UPDATE registry_stations SET expires_at = ? WHERE id = ?", (past, ws_id))
            self.registry.db.conn.commit()

    def _audits(self, action, ws_id=None):
        return [a for a in list(self.central.recent_audits)
                if a["action"] == action and (ws_id is None or a["entity"] == ws_id)]

    def _capture_monitor_frames(self):
        """Envuelve request_socket del Monitor para registrar (enviado, recibido) en el canal con Central."""
        frames = []
        real = WM_WS_M.request_socket

        def spy(sock, msg, *a, **kw):
            resp = real(sock, msg, *a, **kw)
            frames.append((msg, resp))
            return resp
        return frames, patch.object(WM_WS_M, "request_socket", spy)

    def _engine_with_key(self, ws_id, key):
        e = WM_WS_E.WSEngine("fake:9092", "127.0.0.1:1", state_dir=os.path.join(self.tmp, f"eng_{ws_id}"))
        e.ws_id, e.monitor_connected, e.central_connected = ws_id, True, True
        self.assertEqual(e.handle_monitor_request(f"SET_KEY#{key}"), "OK")
        return e

    def _consume(self, engine, messages):
        engine.running = True
        with patch.object(WM_WS_E, "make_consumer", lambda *a, **k: ScriptedConsumer(messages, engine)):
            engine.run_commands_consumer()
        engine.running = True

    def _commands_for(self, ws_id, since):
        return [m for t, m in self.kafka_sent[since:] if t == TOPIC_COMMANDS and m.get("ws") == ws_id]

    # ------------------------------------------------------------------ 1
    def test_01_successful_authentication_delivers_key_over_tls(self):
        mon = self._monitor("WS-61")
        self.assertTrue(mon.ensure_central_connection())
        self.assertIsInstance(mon.central_sock, ssl.SSLSocket, "La autenticación debe ir por TLS")
        self.assertEqual(mon.symmetric_key, self.central.station_keys["WS-61"])
        self.assertTrue(self._audits("AUTH_SUCCESS", "WS-61"))

    # ------------------------------------------------------------------ 2
    def test_02_invalid_expired_and_unregistered_credentials_rejected(self):
        cred = self._register("WS-62")
        cases = {
            "inválida": (f"AUTH#WS-62#CRED-WS-62-FALSA#Zona", "INVALID_CREDENTIAL"),
            "no registrada": (f"AUTH#WS-69#{cred}#Zona", "INVALID_CREDENTIAL"),
            "sin credencial": ("AUTH#WS-62", "INVALID_CREDENTIAL"),
        }
        for name, (msg, code) in cases.items():
            with self.subTest(name), self._raw_tls() as s:
                resp = request_socket(s, msg)
                self.assertTrue(resp.startswith(f"STATUS#KO#{code}"), f"{name}: {resp}")
                self.assertNotIn("WS-69", self.central.station_keys)
        self._expire_token("WS-62")
        with self._raw_tls() as s:
            resp = request_socket(s, f"AUTH#WS-62#{cred}#Zona")
        self.assertTrue(resp.startswith("STATUS#KO#TOKEN_EXPIRED"), resp)
        self.assertNotIn("WS-62", self.central.station_keys, "Sin autenticación válida no hay clave")
        self.assertTrue(self._audits("AUTH_FAILED", "WS-62"))

    # ------------------------------------------------------------------ 3
    def test_03_expired_token_is_renewed_automatically(self):
        mon = self._monitor("WS-63")
        self.assertTrue(mon.ensure_central_connection())
        old_cred = mon.credential
        mon._close_central_sock()
        mon.symmetric_key = None
        self._expire_token("WS-63")
        self.assertTrue(mon.ensure_central_connection(), "El Monitor debe renovar el token y autenticarse")
        self.assertNotEqual(mon.credential, old_cred, "La credencial renovada debe ser distinta")
        self.assertEqual(self.registry.db.check_credential("WS-63", mon.credential), "VALID")

    # ------------------------------------------------------------------ 4
    def test_04_keys_unique_per_station_and_renewed_on_each_authentication(self):
        a, b = self._connected_monitor("WS-64"), self._connected_monitor("WS-65")
        self.assertNotEqual(a.symmetric_key, b.symmetric_key, "Cada WS debe tener su propia clave")
        old_key = a.symmetric_key
        a._close_central_sock()
        a.symmetric_key = None
        self.assertTrue(a.ensure_central_connection())
        self.assertNotEqual(a.symmetric_key, old_key, "Cada autenticación debe entregar una clave nueva")
        # La clave anterior ya no sirve en la sesión nueva
        resp = request_socket(a.central_sock, encrypt_message(old_key, "PING#WS-64#OK#OK"))
        self.assertIn("Fallo de integridad", resp)
        self.assertTrue(a.send_to_central("PING#WS-64#OK#OK"), "Con la clave vigente se recupera")

    # ------------------------------------------------------------------ 5 y 6
    def test_05_ping_leak_fixed_and_replies_are_encrypted(self):
        mon = self._connected_monitor("WS-66")
        frames, spy = self._capture_monitor_frames()
        with spy:
            self.assertTrue(mon.send_to_central("PING#WS-66#OK#OK"))
            self.assertTrue(mon.send_to_central("LEAK#WS-66#SENSOR_KO"))
            self.assertEqual(self.central.stations["WS-66"]["status"], STATUS_LEAK)
            self.assertTrue(mon.send_to_central("FIXED#WS-66"))
            self.assertEqual(self.central.stations["WS-66"]["status"], STATUS_AVAILABLE)
        self.assertEqual(len(frames), 3)
        for sent, reply in frames:
            self.assertTrue(is_encrypted(sent), f"Trama enviada en claro: {sent[:20]}")
            self.assertTrue(is_encrypted(reply), f"Respuesta operativa en claro: {reply[:20]}")
            self.assertTrue(decrypt_message(mon.symmetric_key, reply).startswith("OK"))
        self.assertEqual([decrypt_message(mon.symmetric_key, s).split("#")[0] for s, _ in frames],
                         ["PING", "LEAK", "FIXED"])

    # ------------------------------------------------------------------ 7a
    def test_06_central_rejects_and_audits_plaintext_operational_messages(self):
        sock, key = self._raw_authenticated("WS-67")
        with sock:
            # Sin Engine queda en FUGA tras autenticarse; un PING cifrado con Engine OK la deja DISPONIBLE
            ok = decrypt_message(key, request_socket(sock, encrypt_message(key, "PING#WS-67#OK#OK")))
            self.assertTrue(ok.startswith("OK"))
            self.assertEqual(self.central.stations["WS-67"]["status"], STATUS_AVAILABLE)
            before = self.central.stations["WS-67"]["last_active"]
            for plain in ("PING#WS-67#OK#OK", "LEAK#WS-67#SENSOR_KO", "FIXED#WS-67", "XYZ#WS-67"):
                with self.subTest(plain):
                    resp = request_socket(sock, plain)
                    self.assertTrue(resp.startswith("STATUS#KO#NOT_ENCRYPTED"), resp)
                    self.assertFalse(is_encrypted(resp))
            st = self.central.stations["WS-67"]
            self.assertEqual(st["status"], STATUS_AVAILABLE, "Un LEAK en claro no debe procesarse")
            self.assertEqual(st["last_active"], before, "Un PING en claro no debe contar como latido")
            self.assertEqual(self.central.channel_error("WS-67"), None,
                             "Un mensaje en claro no es una discrepancia de clave")
            self.assertTrue(self._audits("REJECTED_PLAINTEXT", "WS-67"), "El rechazo debe auditarse")
            # La sesión sigue siendo válida para los mensajes cifrados (no se corta la conexión)
            ok = decrypt_message(key, request_socket(sock, encrypt_message(key, "PING#WS-67#OK#OK")))
            self.assertTrue(ok.startswith("OK"))
        # Antes de autenticarse sigue respondiéndose «No autenticado» y AUTH en claro (dentro de TLS) funciona
        with self._raw_tls() as s:
            self.assertEqual(request_socket(s, "PING#WS-67#OK#OK"), "STATUS#KO#No autenticado")

    def test_07_plaintext_rejection_audit_is_rate_limited(self):
        sock, _key = self._raw_authenticated("WS-68")
        with sock:
            for _ in range(10):
                request_socket(sock, "PING#WS-68#OK#OK")
        self.assertEqual(len(self._audits("REJECTED_PLAINTEXT", "WS-68")), 1,
                         "Las repeticiones no deben inundar la auditoría")

    # ------------------------------------------------------------------ 7b
    def test_08_monitor_rejects_plaintext_operational_reply_and_recovers(self):
        mon = self._connected_monitor("WS-70")
        old_key = mon.symmetric_key
        real = WM_WS_M.request_socket
        forged = {"n": 0}

        def plaintext_reply(sock, msg, *a, **kw):
            real(sock, msg, *a, **kw)  # Central responde cifrado; se sustituye por una respuesta en claro
            forged["n"] += 1
            return "OK#BLOCKED"
        with patch.object(WM_WS_M, "request_socket", plaintext_reply):
            self.assertFalse(mon.send_to_central("PING#WS-70#OK#OK"))
        self.assertEqual(forged["n"], 1)
        self.assertFalse(mon.central_blocked, "Una respuesta en claro no debe cambiar el estado del Monitor")
        self.assertIsNone(mon.central_sock, "El Monitor descarta la sesión para re-autenticarse")
        self.assertFalse(mon.key_revoked)
        self.assertFalse(mon.channel_bad_key)
        # Recuperación automática: nueva autenticación con clave nueva en el siguiente envío
        self.assertTrue(mon.send_to_central("PING#WS-70#OK#OK"))
        self.assertNotEqual(mon.symmetric_key, old_key)
        self.assertEqual(mon.symmetric_key, self.central.station_keys["WS-70"])

    # ------------------------------------------------------------------ 7c
    def test_09_plaintext_control_replies_still_handled(self):
        mon = self._connected_monitor("WS-71")
        real = WM_WS_M.request_socket
        for reply, check in (
            ("STATUS#KO#Fallo de integridad o clave invalida: Mensajes no comprensibles",
             lambda: self.assertTrue(mon.channel_bad_key)),
            ("STATUS#KO#No autenticado", lambda: self.assertIsNotNone(mon.symmetric_key)),
        ):
            with self.subTest(reply), patch.object(WM_WS_M, "request_socket",
                                                   lambda s, m, *a, _r=reply, **k: (real(s, m), _r)[1]):
                self.assertFalse(mon.send_to_central("PING#WS-71#OK#OK"))
                check()
        mon.channel_bad_key = False
        with patch.object(WM_WS_M, "request_socket",
                          lambda s, m, *a, **k: (real(s, m), "STATUS#REVOKED#Claves revocadas")[1]):
            self.assertFalse(mon.send_to_central("PING#WS-71#OK#OK"))
        self.assertTrue(mon.key_revoked, "El aviso de revocación en claro debe seguir atendiéndose")
        self.assertIsNone(mon.symmetric_key)

    # ------------------------------------------------------------------ 8
    def test_10_wrong_symmetric_key_detected_and_recovered(self):
        mon = self._connected_monitor("WS-72")
        mon.toggle_bad_key()
        self.assertFalse(mon.send_to_central("PING#WS-72#OK#OK"))
        self.assertTrue(mon.channel_bad_key)
        self.assertIsNotNone(self.central.channel_error("WS-72"), "Central debe registrar la incidencia")
        self.assertFalse(self.central.accepts_new_waterings(self.central.stations["WS-72"]))
        mon.toggle_bad_key()
        self.assertTrue(mon.send_to_central("PING#WS-72#OK#OK"))
        self.assertFalse(mon.channel_bad_key)
        self.assertIsNone(self.central.channel_error("WS-72"))

    # ------------------------------------------------------------------ 9
    def test_11_revocation_and_recovery_from_menu(self):
        mon = self._connected_monitor("WS-73")
        since = len(self.kafka_sent)
        self.assertTrue(self.central.revoke_station_keys("WS-73"))
        self.assertEqual(self.central.stations["WS-73"]["status"], STATUS_OUT_OF_SERVICE)
        block = self._commands_for("WS-73", since)
        self.assertTrue(block, "Central debe enviar un último BLOCK cifrado")
        inner, _ = open_kafka_message(mon.symmetric_key, block[-1], KAFKA_KIND_COMMAND, "WS-73")
        self.assertEqual(inner["cmd"], "BLOCK")
        self.assertFalse(mon.send_to_central("PING#WS-73#OK#OK"))
        self.assertTrue(mon.key_revoked)
        self.assertFalse(mon.ensure_central_connection(), "Sin la opción del menú no se re-autentica")
        mon.reauthenticate()
        self.assertIsNotNone(mon.symmetric_key)
        self.assertTrue(mon.send_to_central("PING#WS-73#OK#OK"))
        self.assertEqual(self.central.stations["WS-73"]["status"], STATUS_AVAILABLE)

    # ------------------------------------------------------------------ 10
    def test_12_reconnection_after_central_crash(self):
        mon = self._connected_monitor("WS-74")
        old_key = mon.symmetric_key
        # Caída de Central: se corta su conexión y arranca otra instancia sin las claves en memoria
        self.central.station_sockets["WS-74"].shutdown(socket.SHUT_RDWR)
        port2, central2 = self._start_central(os.path.join(self.tmp, "central.db"))
        try:
            mon.central_port = port2
            self.assertFalse(mon.send_to_central("PING#WS-74#OK#OK"), "La caída debe detectarse")
            self.assertIsNone(mon.central_sock)
            self.assertTrue(mon.send_to_central("PING#WS-74#OK#OK"), "Debe reconectar y re-autenticarse solo")
            self.assertNotEqual(mon.symmetric_key, old_key)
            self.assertEqual(mon.symmetric_key, central2.station_keys["WS-74"])
            self.assertEqual(central2.stations["WS-74"]["status"], STATUS_AVAILABLE)
        finally:
            central2.running = False

    # ------------------------------------------------------------------ 11 y 12
    def test_13_kafka_commands_and_events_encrypted_and_replays_rejected(self):
        mon = self._connected_monitor("WS-75")
        engine = self._engine_with_key("WS-75", mon.symmetric_key)
        since = len(self.kafka_sent)
        self.assertTrue(self.central.send_ws_command("WS-75", "BLOCK", reason="TEST"))
        cmds = self._commands_for("WS-75", since)
        self.assertEqual(set(cmds[-1]), {"ws", "enc"}, "Solo 'ws' y el texto cifrado viajan visibles")
        self.assertNotIn("BLOCK", json.dumps(cmds[-1]))
        self._consume(engine, [cmds[-1]])
        self.assertEqual(engine.state, "BLOCKED")
        self.assertTrue(self.central.send_ws_command("WS-75", "ACTIVATE"))
        activate = self._commands_for("WS-75", since)[-1]
        self._consume(engine, [activate])
        self.assertEqual(engine.state, "AVAILABLE")
        self._consume(engine, [cmds[-1]])  # BLOCK repetido
        self.assertEqual(engine.state, "AVAILABLE", "Una orden repetida debe rechazarse")

        ev_since = len(self.kafka_sent)
        self.assertTrue(engine.send_event("TELEMETRY", flow=1.0, vol=0.5, op="FO-01", transaction_id="TX-X"))
        evt = [m for t, m in self.kafka_sent[ev_since:] if t == TOPIC_EVENTS][-1]
        self.assertEqual(set(evt), {"ws", "enc"})
        self.assertNotIn("TX-X", json.dumps(evt))
        inner, _ = open_kafka_message(self.central.station_keys["WS-75"], evt, KAFKA_KIND_EVENT, "WS-75")
        self.assertEqual(inner["type"], "TELEMETRY")
        with patch.object(self.central, "handle_ws_event") as handled:
            self.central._process_kafka_event(evt)
            self.central._process_kafka_event(evt)  # repetido
            self.central._process_kafka_event({"ws": "WS-75", "type": "FINISHED"})  # en claro
        self.assertEqual(handled.call_count, 1, "Solo el primer evento auténtico se procesa")

    # ------------------------------------------------------------------ 13
    def test_14_watering_leak_cut_and_finish_over_encrypted_channels(self):
        mon = self._connected_monitor("WS-76")
        engine = self._engine_with_key("WS-76", mon.symmetric_key)
        since = len(self.kafka_sent)
        self.assertTrue(self.central.send_ws_command("WS-76", "START", op="FO-01", duration=0, transaction_id="TX-76"))
        self._consume(engine, [self._commands_for("WS-76", since)[-1]])
        self.assertEqual(engine.state, "WATERING")
        with self.central.lock:
            st = self.central.stations["WS-76"]
            st.update(status=STATUS_WATERING, operator="FO-01", transaction_id="TX-76",
                      start_time=datetime.now().isoformat(), vol=1.5)
        # Fuga cifrada por socket durante el riego: Central corta el riego con un STOP cifrado por Kafka
        since = len(self.kafka_sent)
        self.assertTrue(mon.send_to_central("LEAK#WS-76#SENSOR_KO"))
        self.assertEqual(self.central.stations["WS-76"]["status"], STATUS_LEAK)
        stop = self._commands_for("WS-76", since)
        self.assertTrue(stop, "La fuga debe generar una orden STOP")
        inner, _ = open_kafka_message(mon.symmetric_key, stop[-1], KAFKA_KIND_COMMAND, "WS-76")
        self.assertEqual((inner["cmd"], inner.get("reason")), ("STOP", "LEAK"))
        ev_since = len(self.kafka_sent)
        self._consume(engine, [stop[-1]])
        self.assertNotEqual(engine.state, "WATERING", "El Engine debe finalizar el riego")
        finished = [m for t, m in self.kafka_sent[ev_since:] if t == TOPIC_EVENTS]
        self.assertTrue(finished, "El Engine debe publicar el cierre del riego")
        types = [open_kafka_message(mon.symmetric_key, m, KAFKA_KIND_EVENT, "WS-76")[0]["type"] for m in finished]
        self.assertIn("FINISHED", types)
        # Avería resuelta (cifrada): vuelve a DISPONIBLE
        self.assertTrue(mon.send_to_central("FIXED#WS-76"))
        self.assertEqual(self.central.stations["WS-76"]["status"], STATUS_AVAILABLE)


if __name__ == "__main__":
    unittest.main(verbosity=2)
