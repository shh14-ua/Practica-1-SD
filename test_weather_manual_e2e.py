#!/usr/bin/env python3
"""
Alerta meteorológica durante un riego MANUAL del Engine, de extremo a extremo y con componentes reales:
WM_Registry (HTTPS), WM_Central (sockets TLS + API_Central + Kafka), WM_WS_M, WM_WS_E y WM_W (con su
simulación 'f WS-NN -6' y un OpenWeather local). Kafka real: localhost:9092 o $WM_TEST_KAFKA.

Enunciado (Release 2, WM_W): "Si la temperatura baja de 0ºC (o llueve), notificará la alerta a WM_Central
vía API_Central. La Central enviará un mensaje de parada a la WS. Si se está realizando un riego, el mismo
finalizará con normalidad y posteriormente la WS pasará a modo 'fuera de servicio'. Cuando el clima vuelva
a ser favorable, WM_W notificará la cancelación de la alerta y la WS se restaurará."

  01 's' en el Engine -> REGANDO en Central.
  02 'f WS-NN -6' en WM_W -> alerta en Central vía API_Central; el riego manual SIGUE (Engine regando,
     volumen creciendo, Central REGANDO) y no se autorizan riegos nuevos.
  03 'f' en el Engine -> el riego termina con normalidad (motivo MANUAL) y DESPUÉS: FUERA DE SERVICIO
     en Central y BLOCKED en el Engine; tampoco se admite un riego manual.
  04 'ok WS-NN' en WM_W -> cancelación de la alerta: DISPONIBLE en Central y AVAILABLE en el Engine.
"""
import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
import uuid
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch
import io

ROOT = os.path.dirname(os.path.abspath(__file__))
for p in (ROOT, os.path.join(ROOT, "WM_Central"), os.path.join(ROOT, "WM_WS"), os.path.join(ROOT, "WM_W")):
    if p not in sys.path:
        sys.path.insert(0, p)

import common  # noqa: E402

KAFKA = os.environ.get("WM_TEST_KAFKA", "localhost:9092")
WS = "WS-77"
TOKEN = "token-de-prueba-meteorologia-e2e"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def kafka_available() -> bool:
    host, port = KAFKA.rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=2):
            return True
    except OSError:
        return False


def wait_until(cond, timeout=10.0, step=0.1) -> bool:
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(step)
    return cond()


class FakeOpenWeather(BaseHTTPRequestHandler):
    """OpenWeather local: siempre clima favorable (la helada la simula WM_W con 'f')."""
    def do_GET(self):
        body = json.dumps({"main": {"temp": 18.0}, "weather": [{"main": "Clear"}], "name": "Oslo"}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


@unittest.skipUnless(kafka_available(), f"sin Kafka en {KAFKA}")
class ManualWateringWeatherAlertE2E(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wm_wx_e2e_")
        cls.out = io.StringIO()
        cls.env = patch.dict(os.environ, {"WM_WEATHER_TOKEN": TOKEN,
                                          "OPENWEATHER_URL": "", "WM_WS_CRED_DIR": cls.tmp})
        cls.env.start()
        import WM_Central
        import WM_WS_M
        import WM_WS_E
        import WM_W
        from WM_Registry.WM_Registry import WMRegistry
        run = uuid.uuid4().hex[:8]

        # Central con grupos de Kafka propios de esta ejecución: en el Kafka local puede haber otra Central
        # (pila de desarrollo) con los grupos fijos, que se repartiría los mensajes con la de la prueba
        real_make_consumer = WM_Central.make_consumer

        def own_groups(bootstrap, topics, group_prefix="wm", auto_offset_reset="latest", group_id=None, **kw):
            gid = f"{group_id}-e2e-{run}" if group_id else None
            c = real_make_consumer(bootstrap, topics, group_prefix=group_prefix,
                                   auto_offset_reset="latest", group_id=gid, **kw)
            cls.central_consumers.append(c)
            return c
        cls.central_consumers = []
        real_engine_consumer = WM_WS_E.make_consumer

        def engine_consumer(*a, **kw):
            c = real_engine_consumer(*a, **kw)
            cls.engine_consumers.append(c)
            return c
        cls.engine_consumers = []
        cls.patches = [patch.object(WM_Central, "make_consumer", own_groups),
                       patch.object(WM_WS_E, "make_consumer", engine_consumer)]
        for p in cls.patches:
            p.start()

        # OpenWeather local
        cls.ow = ThreadingHTTPServer(("127.0.0.1", 0), FakeOpenWeather)
        threading.Thread(target=cls.ow.serve_forever, daemon=True).start()
        os.environ["OPENWEATHER_URL"] = f"http://127.0.0.1:{cls.ow.server_address[1]}/data/2.5/weather"

        with redirect_stdout(cls.out):
            reg_port = free_port()
            cls.reg_cert = os.path.join(cls.tmp, "registry_cert.pem")
            cls.registry = WMRegistry(port=reg_port, db_path=os.path.join(cls.tmp, "registry.db"),
                                      cert_file=cls.reg_cert, key_file=os.path.join(cls.tmp, "registry_key.pem"))
            threading.Thread(target=cls.registry.run_server, daemon=True).start()

            cls.central_port, cls.api_port = free_port(), free_port()
            cls.central_cert = os.path.join(cls.tmp, "central_cert.pem")
            cls.central = WM_Central.WMCentral(
                socket_port=cls.central_port, kafka_bootstrap=KAFKA, web_port=cls.api_port,
                db_path=os.path.join(cls.tmp, "central.db"),
                tls_cert=cls.central_cert, tls_key=os.path.join(cls.tmp, "central_key.pem"))
            cls.central.registry_url = f"https://127.0.0.1:{reg_port}"
            cls.central.registry_ca = cls.reg_cert
            cls.central.registry_db_path = os.path.join(cls.tmp, "registry.db")
            cls.central_logs = []
            orig_log = cls.central.log
            cls.central.log = lambda msg, *a, **kw: (cls.central_logs.append(msg), orig_log(msg, *a, **kw))
            for target in (cls.central.run_socket_server, cls.central.run_web_server,
                           cls.central.run_kafka_requests_consumer, cls.central.run_kafka_events_consumer,
                           cls.central.run_kafka_status_publisher):
                threading.Thread(target=target, daemon=True).start()
            # Con un grupo nuevo y 'latest', Kafka solo entrega lo publicado tras asignar la partición:
            # se espera a que los consumidores de Central (peticiones y eventos) la tengan
            assert wait_until(lambda: len(cls.central_consumers) >= 2
                              and all(c.assignment() for c in cls.central_consumers), 30), "Central sin partición"

            engine_port = free_port()
            cls.monitor = WM_WS_M.WSMonitor(
                engine_port=engine_port, central_addr=f"127.0.0.1:{cls.central_port}", ws_id=WS,
                location="Huerta Norte", registry_url=f"https://127.0.0.1:{reg_port}", registry_ca=cls.reg_cert,
                cred_file=os.path.join(cls.tmp, f"{WS}.cred"), central_ca=cls.central_cert)
            threading.Thread(target=cls.monitor.run, daemon=True).start()
            cls.engine = WM_WS_E.WSEngine(kafka_bootstrap=KAFKA, monitor_addr=f"127.0.0.1:{engine_port}",
                                          state_dir=cls.tmp)
            threading.Thread(target=cls.engine.link_monitor, daemon=True).start()
            assert cls.engine.assigned_event.wait(15), "el Monitor no enlazó con el Engine"
            threading.Thread(target=cls.engine.run_commands_consumer, daemon=True).start()
            assert wait_until(lambda: cls.engine_consumers and all(c.assignment() for c in cls.engine_consumers),
                              30), "Engine sin partición de órdenes"

            cities = os.path.join(cls.tmp, "ciudades.json")
            with open(cities, "w") as f:
                json.dump({WS: "Oslo"}, f)
            cls.wmw = WM_W.WeatherControlOffice(f"http://127.0.0.1:{cls.api_port}", cities_file=cities,
                                                api_key="clave-de-prueba", interval=1.0, weather_token=TOKEN)
            threading.Thread(target=cls.wmw.run_monitoring_loop, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        for c in (cls.wmw, cls.engine, cls.monitor, cls.central):
            c.running = False
        cls.ow.shutdown()
        time.sleep(1.5)
        for p in cls.patches:
            p.stop()
        cls.env.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    # ------------------------------------------------------------------ utilidades
    def st(self):
        return self.central.stations.get(WS, {})

    def both(self, c_status, e_state, timeout=10):
        return wait_until(lambda: self.st().get("status") == c_status and self.engine.state == e_state, timeout)

    def wmw_menu(self, line):
        """Misma orden que el menú de WM_W ('f WS-77 -6', 'ok WS-77'): se ejecuta su intérprete real."""
        with patch.object(sys, "stdin", io.StringIO(line + "\n")), redirect_stdout(self.out), \
                patch.object(time, "sleep", lambda *_: None):
            self.wmw.run_cli_menu()  # termina al agotarse la entrada (como un EOF)

    def history_reasons(self):
        with self.central._get_db() as db:
            return [r["reason"] for r in db.execute(
                "SELECT reason FROM watering_history WHERE ws_id = ? ORDER BY rowid", (WS,)).fetchall()]

    # ------------------------------------------------------------------ prueba
    def test_manual_watering_continues_during_alert_then_out_of_service_then_restored(self):
        # 0. Estación operativa y WM_W notificando clima favorable vía API_Central
        self.assertTrue(self.both(common.STATUS_AVAILABLE, "AVAILABLE", 30), (self.st().get("status"), self.engine.state))
        self.assertTrue(wait_until(lambda: (self.central.weather_status.get(WS) or {}).get("city") == "Oslo", 15))
        self.assertNotIn(WS, self.central.weather_alerts)

        # 1. 's' en el Engine
        with redirect_stdout(self.out):
            self.engine.start_watering("MANUAL", 0)
        self.assertEqual(self.engine.state, "WATERING")
        self.assertTrue(wait_until(lambda: self.st().get("status") == common.STATUS_WATERING, 10),
                        f"Central ve el riego manual (REGANDO). Últimos mensajes de Central: {self.central_logs[-8:]}")
        print("  -> 01: riego manual iniciado con 's'; Central lo muestra REGANDO.")

        # 2. 'f WS-77 -6' en WM_W: la alerta llega a Central por API_Central
        self.wmw_menu(f"f {WS} -6")
        self.assertTrue(wait_until(lambda: WS in self.central.weather_alerts, 10), "alerta registrada en Central")
        self.assertTrue(wait_until(lambda: getattr(self.engine, "pending_weather_block", False) or self.engine.state != "WATERING", 10),
                        f"STOP(WEATHER_ALERT) en el Engine. Central={self.st().get('status')} Engine={self.engine.state} "
                        f"| Central: {self.central_logs[-6:]}")
        vol0 = self.engine.accumulated_vol
        for _ in range(6):  # durante 6 s (más de un ciclo de WM_W) la estación sigue regando
            time.sleep(1.0)
            self.assertEqual(self.engine.state, "WATERING", "la alerta NO interrumpe el riego manual")
            self.assertEqual(self.st().get("status"), common.STATUS_WATERING,
                             "Central sigue mostrando REGANDO mientras el riego continúa")
        self.assertGreater(self.engine.accumulated_vol, vol0, "el Engine sigue regando (volumen creciente)")
        with redirect_stdout(self.out):
            ok, _ = self.central.request_watering("FO-01", WS, 5)
        self.assertFalse(ok, "no se autorizan riegos nuevos durante la alerta")
        print("  -> 02: helada -6 ºC desde WM_W: el riego manual continúa, Central muestra REGANDO y deniega riegos nuevos.")

        # 3. 'f' en el Engine: termina con normalidad y después FUERA DE SERVICIO
        with redirect_stdout(self.out):
            self.engine.finish_watering("MANUAL")
        self.assertTrue(self.both(common.STATUS_OUT_OF_SERVICE, "BLOCKED"), (self.st().get("status"), self.engine.state))
        self.assertTrue(wait_until(lambda: self.history_reasons() == ["MANUAL"], 10), self.history_reasons())
        with redirect_stdout(self.out):
            self.engine.start_watering("MANUAL", 0)
        self.assertEqual(self.engine.state, "BLOCKED", "tampoco se admite un riego manual durante la alerta")
        print("  -> 03: 'f' termina el riego con normalidad (MANUAL) y después la WS queda FUERA DE SERVICIO.")

        # 4. 'ok WS-77' en WM_W: cancelación y restauración
        self.wmw_menu(f"ok {WS}")
        self.assertTrue(wait_until(lambda: WS not in self.central.weather_alerts, 10))
        self.assertTrue(self.both(common.STATUS_AVAILABLE, "AVAILABLE"), (self.st().get("status"), self.engine.state))
        print("  -> 04: cancelación de la alerta desde WM_W: la WS vuelve a DISPONIBLE.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
