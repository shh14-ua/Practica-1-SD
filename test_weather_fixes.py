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
"""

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
