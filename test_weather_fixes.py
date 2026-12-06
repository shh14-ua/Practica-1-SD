#!/usr/bin/env python3
"""
test_weather_fixes.py: correcciones tras las pruebas meteorológicas reales (bloque 9).

OpenWeather simulado (servidor local); WM_W, API_Central (HTTP) y SQLite reales; Kafka simulado.
  1. Errores de ciudades retiradas: se limpian al cambiar ciudades por fichero o por menú y tras
     reiniciar WM_W; nunca se borran errores de ciudades configuradas ni alertas vigentes.
  2. Límite de consultas: aviso cuando las ciudades DISTINTAS superan 60 consultas/min (no por WS).
  3. Caída de WM_W: aviso único en Central/API tras el umbral, sin tocar estaciones ni alertas, y
     retirada del aviso al volver a recibir datos.
  4. Mensajes: texto de la guía para fallos de conexión; detalle para errores identificables.
  5. Fallos intermitentes (laboratorio): sin peticiones solapadas ni avisos tardíos desordenados,
     ciclo dentro de los 4 s, Central no confunde "OpenWeather caído" con "WM_W caído" y un fallo
     de OpenWeather no altera estaciones, alertas ni riegos; los fallos reales se siguen mostrando.
"""
import threading

import json
import os
import sys
import time
import unittest
import urllib.request
from unittest.mock import patch

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from test_weather import WeatherTestBase, FakeOpenWeather, ow_body
import WM_Central
from WM_W.WM_W import WeatherControlOffice
from common import STATUS_AVAILABLE, STATUS_OUT_OF_SERVICE


class Base(WeatherTestBase):
    def errors(self):
        with urllib.request.urlopen(f"{self.base}/api/weather", timeout=3) as r:
            return json.loads(r.read()).get("weather_errors", {})

    def feed(self):
        with urllib.request.urlopen(f"{self.base}/api/status", timeout=3) as r:
            return json.loads(r.read()).get("weather_feed", {})

    def ready(self, ws):
        self.central.register_station(ws, "Zona")
        with self.central.lock:
            self.central.stations[ws]["status"] = STATUS_AVAILABLE
            self.central.stations[ws]["engine_ok"] = True

    def audits(self, action):
        return [a for a in self.central.recent_audits if a["action"] == action]

    def budget_logs(self, cities):
        """El aviso se emite al cargar las ciudades (en el constructor, antes de redirigir el log de
        la prueba): se repite la comprobación con el log ya capturado."""
        w = self.wco(cities)
        w._budget_checked_for = None
        w._check_query_budget()
        return w


class RemovedCityErrorTests(Base):
    def test_01_file_change_clears_only_removed_city(self):
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(12), 0), "Paris": (200, ow_body(10), 0)}
        w = self.wco({"WS-01": "Madrid", "WS-02": "ZzzNoExiste", "WS-03": "Atlantida"})
        w.run_cycle()
        self.assertEqual(set(self.errors()), {"zzznoexiste", "atlantida"})
        # Se sustituye una ciudad errónea; la otra sigue configurada y su error debe conservarse
        with open(w._cities_path(), "w") as f:
            json.dump({"WS-01": "Madrid", "WS-02": "Paris", "WS-03": "Atlantida"}, f)
        os.utime(w._cities_path(), (time.time() + 2, time.time() + 2))
        w.run_cycle()
        self.assertEqual(set(self.errors()), {"atlantida"}, "solo se retira la ciudad que ya no se consulta")
        self.assertEqual(len(self.audits("WEATHER_ERROR_CLEARED")), 1)
        self.assertEqual(self.audits("WEATHER_RESTORED"), [], "una ciudad retirada no es una recuperación")

    def test_02_menu_change_clears_removed_city(self):
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(12), 0)}
        w = self.wco({"WS-01": "ZzzNoExiste"})
        w.run_cycle()
        self.assertIn("zzznoexiste", self.errors())
        w.set_station_city("WS-01", "Madrid")
        self.assertEqual(self.errors(), {})

    def test_03_restart_of_wm_w_clears_stale_errors_from_previous_run(self):
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(12), 0)}
        w1 = self.wco({"WS-01": "ZzzNoExiste"})
        w1.run_cycle()
        self.assertIn("zzznoexiste", self.errors())
        # Nuevo WM_W (sin memoria de errores) con otra configuración: al arrancar consulta a Central
        w2 = self.wco({"WS-01": "Madrid"})
        w2.clear_errors_of_unconfigured_cities()
        self.assertEqual(self.errors(), {})

    def test_04_city_change_never_cancels_active_alert_without_valid_data(self):
        self.ready("WS-01")
        FakeOpenWeather.responses = {"Oslo": (200, ow_body(-4, "Snow"), 0)}
        w = self.wco({"WS-01": "Oslo"})
        w.run_cycle()
        self.assertIn("WS-01", self.central.weather_alerts)
        # Cambio a una ciudad inexistente: se retira el error de nada, pero la alerta sigue vigente
        w.set_station_city("WS-01", "ZzzNoExiste")
        w.run_cycle()
        self.assertIn("WS-01", self.central.weather_alerts, "sin dato válido no se cancela la alerta")
        self.assertEqual(self.central.stations["WS-01"]["status"], STATUS_OUT_OF_SERVICE)
        self.assertIn("zzznoexiste", self.errors())


class QueryBudgetTests(Base):
    def test_05_warns_when_distinct_cities_exceed_limit(self):
        w = self.budget_logs({"WS-01": "A", "WS-02": "B", "WS-03": "C", "WS-04": "D", "WS-05": "E"})
        self.assertTrue(any("AVISO" in l and "75 consultas/min" in l for l in self.logs), self.logs)
        self.assertEqual(w.interval, 4.0, "la frecuencia de 4 s no cambia")

    def test_06_shared_city_does_not_count_twice(self):
        self.budget_logs({f"WS-{i:02d}": "Madrid" if i % 2 else "Seville" for i in range(1, 11)})
        self.assertFalse(any("AVISO" in l for l in self.logs), "10 WS en 2 ciudades no superan el límite")
        self.assertTrue(any("2 ciudades distintas -> 30/min" in l for l in self.logs), self.logs)

    def test_07_warning_after_runtime_change(self):
        w = self.wco({"WS-01": "A"})
        self.logs.clear()
        for i, c in enumerate("BCDEF", start=2):
            w.set_station_city(f"WS-0{i}", c)
        self.assertTrue(any("AVISO" in l and "75 consultas/min" in l for l in self.logs), self.logs)


class WeatherFeedTests(Base):
    def test_08_feed_lost_once_and_restored_without_touching_stations(self):
        self.ready("WS-01")
        FakeOpenWeather.responses = {"Oslo": (200, ow_body(-4, "Snow"), 0)}
        w = self.wco({"WS-01": "Oslo"})
        self.assertEqual(self.feed()["status"], "SIN_CONTACTO")
        w.run_cycle()
        self.assertEqual(self.feed()["status"], "OK")
        alert_before = dict(self.central.weather_alerts["WS-01"])
        status_before = self.central.stations["WS-01"]["status"]
        weather_before = dict(self.central.weather_status["WS-01"])
        with patch.object(WM_Central.WMCentral, "WEATHER_FEED_STALE_SECONDS", 0.3):
            time.sleep(0.4)
            for _ in range(5):  # varias comprobaciones: un único aviso por episodio
                self.central.check_weather_feed()
            self.assertEqual(self.feed()["status"], "SIN_DATOS")
        self.assertEqual(len(self.audits("WEATHER_FEED_LOST")), 1)
        self.assertEqual(self.central.weather_alerts["WS-01"], alert_before, "la alerta vigente no cambia")
        self.assertEqual(self.central.stations["WS-01"]["status"], status_before, "estado operativo intacto")
        self.assertEqual(self.central.weather_status["WS-01"], weather_before, "se conserva el último clima")
        w.run_cycle()  # WM_W vuelve a transmitir
        self.assertEqual(self.feed()["status"], "OK")
        self.assertEqual(len(self.audits("WEATHER_FEED_RESTORED")), 1)

    def test_09_feed_lost_does_not_block_watering(self):
        self.ready("WS-02")
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(15), 0)}
        w = self.wco({"WS-02": "Madrid"})
        w.run_cycle()
        with patch.object(WM_Central.WMCentral, "WEATHER_FEED_STALE_SECONDS", 0.1):
            time.sleep(0.2)
            self.central.check_weather_feed()
        self.assertEqual(self.feed()["status"], "SIN_DATOS")
        with self.central.lock:
            self.central.station_keys["WS-02"] = "k"
        with patch.object(WM_Central, "seal_kafka_message", lambda *a, **k: {"ws": "WS-02", "enc": "x"}):
            ok, msg = self.central.request_watering("FO-01", "WS-02", 5)
        self.assertTrue(ok, msg)

    def test_10_rejected_requests_do_not_count_as_feed(self):
        self.central.check_weather_feed()
        req = urllib.request.Request(f"{self.base}/api/weather/error", method="POST",
                                     data=json.dumps({"city": "X", "error": "", "detail": ""}).encode(),
                                     headers={"Content-Type": "application/json", "X-Weather-Token": "malo"})
        try:
            urllib.request.urlopen(req, timeout=3)
        except Exception:
            pass
        self.assertEqual(self.feed()["status"], "SIN_CONTACTO")


class IntermittentFailureTests(Base):
    def slow_central(self, w, delay_first_put=0.0, fail_first_put=False, delay_all=0.0):
        """Envuelve las peticiones a API_Central: retardo y fallo opcional del primer PUT."""
        orig, st = w._central_request, {"n_put": 0, "inflight": 0, "max": 0}
        lk = threading.Lock()

        def wrapped(method, path, payload=None):
            with lk:
                st["inflight"] += 1
                st["max"] = max(st["max"], st["inflight"])
                first = method == "PUT" and st["n_put"] == 0
                if method == "PUT":
                    st["n_put"] += 1
            try:
                time.sleep(delay_all)
                if first and delay_first_put:
                    time.sleep(delay_first_put)
                    if fail_first_put:
                        return 0
                return orig(method, path, payload)
            finally:
                with lk:
                    st["inflight"] -= 1
        w._central_request = wrapped
        return st

    def test_12_slow_put_not_overlapped_and_no_late_false_warning(self):
        self.ready("WS-01")
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(12), 0)}
        w = self.wco({"WS-01": "Madrid"}, interval=1.0)
        st = self.slow_central(w, delay_first_put=2.5, fail_first_put=True)
        for _ in range(5):
            t = time.monotonic()
            w.run_cycle()
            time.sleep(max(0.0, 1.0 - (time.monotonic() - t)))
        time.sleep(0.5)
        self.assertEqual(st["max"], 1, "nunca dos notificaciones simultáneas de la misma WS")
        seq = [m for m in self.logs if "API_Central" in m and "WS-01" in m]
        self.assertEqual(len(seq), 2, seq)
        self.assertIn("no accesible", seq[0], "el fallo real se muestra")
        self.assertIn("correcta", seq[-1], "el último aviso refleja el último resultado")

    def test_13_cycle_fits_interval_with_slow_services(self):
        self.ready("WS-01")
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(12), 0.7)}
        w = self.wco({"WS-01": "Madrid"}, interval=1.5)
        self.slow_central(w, delay_all=0.9)
        t = time.monotonic()
        w.run_cycle()
        self.assertLessEqual(time.monotonic() - t, 1.5, "el ciclo no supera el intervalo")
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(12), 5)}   # OpenWeather colgado
        t = time.monotonic()
        w.run_cycle()
        self.assertLessEqual(time.monotonic() - t, 1.5)

    def test_14_hung_openweather_not_queried_again_on_top(self):
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(12), 3.0)}
        w = self.wco({"WS-01": "Madrid"}, interval=1.0)
        w.ow_timeout = 5.0
        FakeOpenWeather.requests.clear()
        for _ in range(3):
            w.run_cycle()
        self.assertEqual(FakeOpenWeather.requests.count("Madrid"), 1, "sin consultas solapadas")
        self.assertTrue(any("no respondió a tiempo" in m for m in self.logs), "el retraso real se muestra")

    def test_14b_slow_but_steady_openweather_does_not_flap(self):
        """OpenWeather responde siempre, pero algo después del límite del ciclo: es un fallo
        continuo (un único aviso), no una sucesión de errores y recuperaciones."""
        # Responde a los 0,8 s: después de empezar el ciclo siguiente (0,6 s) y dentro de su espera
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(12), 0.8)}
        w = self.wco({"WS-01": "Madrid"}, interval=0.6)     # ciclo: espera máxima de 0,35 s
        w.ow_timeout = 2.0                                  # sin corte del socket antes de la respuesta
        for _ in range(8):
            t = time.monotonic()
            w.run_cycle()
            time.sleep(max(0.0, 0.6 - (time.monotonic() - t)))
        self.assertEqual(sum("Imposible acceder al clima" in m for m in self.logs), 1, self.logs)
        self.assertEqual(sum("vuelve a responder" in m for m in self.logs), 0, self.logs)
        self.assertEqual(len(self.audits("WEATHER_ERROR")), 1)

    def test_15_openweather_outage_is_not_reported_as_wm_w_down(self):
        self.ready("WS-01")
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(12), 0)}
        w = self.wco({"WS-01": "Madrid"}, interval=0.5)
        w.run_cycle()
        FakeOpenWeather.responses = {"Madrid": (503, {"cod": 503}, 0)}
        with patch.object(WM_Central.WMCentral, "WEATHER_FEED_STALE_SECONDS", 0.6):
            for _ in range(6):
                w.run_cycle()
                self.central.check_weather_feed()
                time.sleep(0.2)
            self.assertEqual(self.feed()["status"], "OK")
        self.assertEqual(self.audits("WEATHER_FEED_LOST"), [])
        self.assertIn("madrid", self.errors(), "el fallo de OpenWeather sigue publicado")
        self.assertEqual(len(self.audits("WEATHER_ERROR")), 1, "el aviso repetido no se duplica")
        self.assertEqual(sum("Imposible acceder al clima" in m for m in self.logs), 1)
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(12), 0)}
        w.interval = 4.0        # ciclo completo: la retirada del aviso termina dentro del ciclo
        w.run_cycle()
        self.assertNotIn("madrid", self.errors())
        self.assertEqual(len(self.audits("WEATHER_RESTORED")), 1)

    def test_15b_restore_is_audited_once_whichever_message_arrives_first(self):
        """WM_W envía en paralelo el clima válido y la retirada del aviso: sea cual sea el orden de
        llegada, la recuperación se audita exactamente una vez."""
        self.ready("WS-01")
        for first_weather in (True, False):
            before = len(self.audits("WEATHER_RESTORED"))
            self.central.handle_weather_error("Madrid", "HTTP 503", "", "127.0.0.1")
            if first_weather:
                self.central.handle_weather_alert("WS-01", "Madrid", 12.0, "Clear", False, "", "127.0.0.1")
                self.central.handle_weather_error("Madrid", "", "", "127.0.0.1")
            else:
                self.central.handle_weather_error("Madrid", "", "", "127.0.0.1")
                self.central.handle_weather_alert("WS-01", "Madrid", 12.0, "Clear", False, "", "127.0.0.1")
            self.assertNotIn("madrid", self.errors())
            self.assertEqual(len(self.audits("WEATHER_RESTORED")) - before, 1,
                             f"recuperación no auditada una vez (clima primero={first_weather})")

    def test_16_openweather_failure_keeps_station_alert_and_watering(self):
        self.ready("WS-02")
        FakeOpenWeather.responses = {"Oslo": (200, ow_body(-4, "Snow"), 0)}
        w = self.wco({"WS-02": "Oslo"})
        w.run_cycle()
        alert_before = dict(self.central.weather_alerts["WS-02"])
        weather_before = dict(self.central.weather_status["WS-02"])
        status_before = self.central.stations["WS-02"]["status"]
        FakeOpenWeather.responses = {"Oslo": (200, ow_body(15), 5)}   # sin respuesta a tiempo
        for _ in range(2):
            w.run_cycle()
        self.assertEqual(self.central.weather_alerts["WS-02"], alert_before)
        self.assertEqual(self.central.weather_status["WS-02"], weather_before)
        self.assertEqual(self.central.stations["WS-02"]["status"], status_before)
        # Un riego en estación sin alerta no se ve afectado por el fallo de OpenWeather
        self.ready("WS-03")
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(15), 0)}
        w2 = self.wco({"WS-03": "Madrid"})
        w2.run_cycle()
        FakeOpenWeather.responses = {"Madrid": (503, {"cod": 503}, 0)}
        w2.run_cycle()
        with self.central.lock:
            self.central.station_keys["WS-03"] = "k"
        with patch.object(WM_Central, "seal_kafka_message", lambda *a, **k: {"ws": "WS-03", "enc": "x"}):
            ok, msg = self.central.request_watering("FO-01", "WS-03", 5)
        self.assertTrue(ok, msg)
        with self.central.lock:     # sin Engine real: se retira la solicitud para que su temporizador
            self.central.stations["WS-03"]["pending_start"] = False   # de 10 s no actúe tras la prueba

    def test_17_connection_failing_instantly_is_retried_once(self):
        w = self.wco({"WS-01": "Madrid"})
        calls = []

        def flaky(city):
            calls.append(city)
            return (None, "SIN_RED") if len(calls) == 1 else ({"ok": 1}, None)
        w.fetch_openweather = flaky
        self.assertEqual(w._fetch_until("Madrid", time.monotonic() + 3), ({"ok": 1}, None))
        calls.clear()
        w.fetch_openweather = lambda city: (calls.append(city), (None, "SIN_RED"))[1]
        self.assertEqual(w._fetch_until("Madrid", time.monotonic() + 3), (None, "SIN_RED"),
                         "un fallo persistente se sigue informando")
        self.assertEqual(len(calls), 2)

    def test_18_restart_clears_error_of_configured_city_when_data_returns(self):
        self.central.handle_weather_error("Madrid", "TIMEOUT", "sin respuesta")
        FakeOpenWeather.responses = {"Madrid": (200, ow_body(12), 0)}
        w = self.wco({"WS-01": "Madrid"})
        w.clear_errors_of_unconfigured_cities()
        self.assertIn("madrid", self.errors(), "una ciudad configurada no se limpia sin dato válido")
        w.run_cycle()
        self.assertNotIn("madrid", self.errors())


class MessageTests(unittest.TestCase):
    def test_11_connectivity_uses_guide_text_identifiable_shows_detail(self):
        msg = WeatherControlOffice.weather_error_message
        self.assertTrue(msg("Madrid", "TIMEOUT", "no respondió").startswith(
            "Imposible acceder al clima. Conexión con OpenWeather no disponible"))
        self.assertTrue(msg("Madrid", "HTTP 503", "error").startswith(
            "Imposible acceder al clima. Conexión con OpenWeather no disponible"))
        m404 = msg("Zzz", "HTTP 404", "ciudad no encontrada en OpenWeather")
        self.assertTrue(m404.startswith("Imposible acceder al clima"))
        self.assertIn("ciudad no encontrada", m404)
        self.assertNotIn("Conexión con OpenWeather no disponible", m404)
        c = WM_Central.WMCentral.weather_error_text
        self.assertIn("Conexión con OpenWeather no disponible", c("Madrid", "SIN_RED", "sin red"))
        self.assertIn("clave de OpenWeather no válida", c("Madrid", "HTTP 401", "clave de OpenWeather no válida"))
        self.assertNotIn("Conexión con OpenWeather no disponible", c("Zzz", "HTTP 404", "ciudad no encontrada"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
