#!/usr/bin/env python3
"""
test_channel_incident_views.py: coherencia de los interfaces ante una incidencia de cifrado (opción 'x'
del Monitor) y precisión de las temperaturas entre WM_W y el Front.

Problema 1. Una WS DISPONIBLE con el canal cifrado en fallo conserva su estado operativo (la máquina de
estados del enunciado no cambia), pero NO admite nuevos riegos. Se comprueba que esa condición llega igual
a todos los interfaces:
  - Central: deniega el riego y publica en Kafka (ws_status) channel_error y available_for_watering;
  - API_Central: /api/status y /api/stations exponen los mismos campos;
  - WM_FO: el listado 'l' indica "NO (cifrado)" y el motivo; las demás WS siguen "Admite";
  - Front (ejecutado en Node con su código real): punto amarillo en el mapa, aviso en la tabla y en el
    detalle, botón de riego oculto, contador propio; sin incidencia, todo verde y sin avisos;
  - consola de Central: línea de incidencia bajo la WS;
  - recuperación al restaurar la clave (x) sin reiniciar nada; revocación (k) y alertas climáticas
    conservan su prioridad.
Problema 2. WM_W y el Front muestran la misma temperatura con 2 decimales; Central conserva el valor
original sin redondear y las alertas por helada se deciden con ese valor (también cerca de 0 ºC).

Uso: python3 test_channel_incident_views.py
"""

import io
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
from contextlib import redirect_stdout
from unittest.mock import patch

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
for p in (ROOT_DIR, os.path.join(ROOT_DIR, "WM_Central"), os.path.join(ROOT_DIR, "WM_WS"),
          os.path.join(ROOT_DIR, "WM_FO"), os.path.join(ROOT_DIR, "WM_W")):
    if p not in sys.path:
        sys.path.insert(0, p)

import WM_Central
import WM_FO
import WM_W
import WM_WS_M
from common import (STATUS_AVAILABLE, STATUS_OUT_OF_SERVICE, STATUS_WATERING, TOPIC_STATUS,
                    station_accepts_waterings, station_incident_text)
from wm_crypto import generate_symmetric_key
from WM_Registry.WM_Registry import WMRegistry

NODE = shutil.which("node")
FRONT = os.path.join(ROOT_DIR, "front", "public", "index.html")
CENTRAL_DASHBOARD = os.path.join(ROOT_DIR, "WM_Central", "dashboard.html")
YELLOW, GREEN = "#eab308", "#22c55e"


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


def fo_listing(snapshot, op="FO-03") -> str:
    """Salida del comando 'l' de un FO que ha recibido este snapshot de ws_status (sin Kafka)."""
    fo = WM_FO.FieldOperator.__new__(WM_FO.FieldOperator)
    fo.op_id, fo.duplicate_id = op, False
    fo.stations_status = json.loads(json.dumps(snapshot))   # como llega por Kafka (JSON)
    fo.last_central_status_ts = time.time()
    _, out = quiet(fo.list_stations)
    return out


def fo_row(listing: str, ws_id: str) -> str:
    return next(line for line in listing.splitlines() if line.startswith(ws_id))


# ------------------------------------------------------------------------------
# Front ejecutado en Node: el script REAL de index.html con un DOM mínimo simulado
# ------------------------------------------------------------------------------
NODE_HARNESS = r"""
const fs = require('fs');
const html = fs.readFileSync(process.argv[2], 'utf8');
const scripts = [...html.matchAll(/<script(?![^>]*src)[^>]*>([\s\S]*?)<\/script>/g)].map(m => m[1]).join('\n');
const els = {};
function mkEl(id) {
  if (els[id]) return els[id];
  const classes = new Set();
  const base = { id, innerHTML: '', innerText: '', style: {}, value: '', children: [], dataset: {}, className: '',
    scrollTop: 0, scrollHeight: 0, clientHeight: 0,
    classList: { add: c => classes.add(c), remove: c => classes.delete(c), contains: c => classes.has(c),
                 toggle: (c, f) => ((f === undefined ? !classes.has(c) : f) ? classes.add(c) : classes.delete(c)) },
    addEventListener() {}, appendChild() {}, querySelector: () => mkEl(id + '_q'), querySelectorAll: () => [],
    setAttribute() {}, getAttribute: () => null };
  return (els[id] = new Proxy(base, { get: (t, k) => (k in t ? t[k] : (typeof k === 'string' ? () => {} : undefined)) }));
}
global.__els = els;
global.document = { getElementById: mkEl, querySelector: () => mkEl('_q'), querySelectorAll: () => [],
  addEventListener() {}, createElement: () => mkEl('_n' + Math.random()), body: mkEl('body'), visibilityState: 'visible' };
global.window = global; global.setInterval = () => 0; global.setTimeout = () => 0; global.clearTimeout = () => {};
global.fetch = () => new Promise(() => {});
global.sessionStorage = { getItem: () => null, setItem() {}, removeItem() {} }; global.localStorage = global.sessionStorage;
global.location = { hash: '', search: '' }; global.navigator = {}; global.alert = () => {}; global.prompt = () => null;
const driver = `
  const SCEN = JSON.parse(process.env.WM_SCENARIO);
  allStations = SCEN.stations; currentSelectedWs = SCEN.selected;
  updateHeaderPills(allStations, {}, {}, {});
  renderGlobalBanners(); renderMap(); renderDetails(); renderStationsTable();
  const out = {};
  for (const id of ['svg-stations-group', 'stationsTableBody', 'detail-badge', 'detail-alerts', 'cnt-available',
                    'cnt-incident', 'global-banners']) {
    const e = __els[id] || {}; out[id] = { html: e.innerHTML || '', text: String(e.innerText ?? ''), cls: e.className || '' };
  }
  out.temps = (SCEN.temps || []).map(formatTemp);
  console.log(JSON.stringify(out));
`;
(0, eval)(scripts + '\n' + driver);
"""


def run_front(stations, selected, temps=()):
    tmp = tempfile.mkdtemp(prefix="wm_front_js_")
    try:
        harness = os.path.join(tmp, "harness.js")
        with open(harness, "w", encoding="utf-8") as fh:
            fh.write(NODE_HARNESS)
        env = dict(os.environ, WM_SCENARIO=json.dumps({"stations": stations, "selected": selected,
                                                       "temps": list(temps)}))
        res = subprocess.run([NODE, harness, FRONT], capture_output=True, text=True, env=env, timeout=30)
        if res.returncode != 0:
            raise AssertionError(f"El Front falla en Node: {res.stderr[-2000:]}")
        return json.loads(res.stdout.strip().splitlines()[-1])
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def map_node(svg_html: str, ws_id: str) -> str:
    start = svg_html.index(f"selectStation('{ws_id}')")
    end = svg_html.find("</g>", start)
    return svg_html[start:end]


def table_row(tbody_html: str, ws_id: str) -> str:
    start = tbody_html.index(f"selectStation('{ws_id}')")
    end = tbody_html.find("</tr>", start)
    return tbody_html[start:end]


# ------------------------------------------------------------------------------
# Central con Kafka simulado (registra lo que publicaría) y API_Central real
# ------------------------------------------------------------------------------
class CentralBase(unittest.TestCase):
    STATIONS = ["WS-01", "WS-02", "WS-03", "WS-04", "WS-05", "WS-06"]

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wm_incident_")
        self.sent = []
        self.patches = [
            patch.object(WM_Central, "ensure_topics", lambda *a, **k: None),
            patch.object(WM_Central, "make_producer", lambda *a, **k: "FAKE"),
            patch.object(WM_Central, "send_kafka", lambda prod, topic, msg, **k: self.sent.append((topic, msg)) or True),
        ]
        for p in self.patches:
            p.start()
        self.web_port = free_port()
        self.central = WM_Central.WMCentral(socket_port=0, kafka_bootstrap="fake:9092", web_port=self.web_port,
                                            db_path=os.path.join(self.tmp, "central.db"))
        for ws in self.STATIONS:
            quiet(self.central.register_station, ws, f"Zona {ws}")
            with self.central.lock:
                st = self.central.stations[ws]
                st["status"], st["engine_ok"] = STATUS_AVAILABLE, True
                self.central.station_keys[ws] = generate_symmetric_key()

    def tearDown(self):
        self.central.running = False
        srv = getattr(self.central, "_web_server", None)
        if srv is not None:
            srv.shutdown()
            srv.server_close()
        for p in reversed(self.patches):
            p.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def snapshot(self):
        """Snapshot que Central publica en ws_status, tal como lo recibe un FO (JSON)."""
        return json.loads(json.dumps(self.central._status_snapshot()))

    def by_id(self, items):
        return {s["id"]: s for s in items}

    def api(self, path):
        if getattr(self.central, "_web_server", None) is None:
            threading.Thread(target=self.central.run_web_server, daemon=True).start()
            self.assertTrue(wait_until(lambda: port_open(self.web_port), 5))
        with urllib.request.urlopen(f"http://127.0.0.1:{self.web_port}{path}", timeout=5) as r:
            return json.loads(r.read().decode("utf-8"))

    def break_channel(self, ws="WS-03", frames=3):
        for _ in range(frames):
            quiet(self.central._channel_integrity_failed, ws, "10.0.0.13")

    def restore_channel(self, ws="WS-03"):
        quiet(self.central._channel_integrity_restored, ws, "10.0.0.13", "mensajes descifrados correctamente")


class CentralKafkaFoTests(CentralBase):
    def test_01_without_incident_everything_available(self):
        snap = self.by_id(self.snapshot())
        for ws in self.STATIONS:
            self.assertEqual(snap[ws]["status"], STATUS_AVAILABLE)
            self.assertIsNone(snap[ws]["channel_error"])
            self.assertTrue(snap[ws]["available_for_watering"])
        listing = fo_listing(list(snap.values()))
        for ws in self.STATIONS:
            self.assertIn("Admite", fo_row(listing, ws))
        self.assertNotIn("INCIDENCIA", listing)
        self.assertNotIn("NO (cifrado)", listing)

    def test_02_bad_key_is_published_and_listed_by_fo(self):
        self.break_channel(frames=112)
        snap = self.by_id(self.snapshot())
        ws3 = snap["WS-03"]
        self.assertEqual(ws3["status"], STATUS_AVAILABLE, "El estado operativo no cambia (máquina de estados)")
        self.assertFalse(ws3["available_for_watering"])
        self.assertEqual(ws3["channel_error"]["count"], 112)
        for ws in self.STATIONS:
            if ws != "WS-03":
                self.assertTrue(snap[ws]["available_for_watering"], ws)
                self.assertIsNone(snap[ws]["channel_error"], ws)
        listing = fo_listing(list(snap.values()))
        row = fo_row(listing, "WS-03")
        self.assertIn("NO (cifrado)", row)
        self.assertIn("\033[43;30m", row, "DISPONIBLE en amarillo, no en verde")
        self.assertIn("[INCIDENCIA] Imposible conectar con WS-03. Mensajes no comprensibles", listing)
        self.assertIn("112 tramas rechazadas). WS no disponible para nuevos riegos.", listing)
        for ws in self.STATIONS:
            if ws != "WS-03":
                self.assertIn("Admite", fo_row(listing, ws))
                self.assertIn("\033[42;30m", fo_row(listing, ws))

    def test_03_watering_denied_only_for_affected_station(self):
        self.break_channel()
        (ok, msg), _ = quiet(self.central.request_watering, "FO-03", "WS-03", 10)
        self.assertFalse(ok)
        self.assertIn("DENEGADO: WS WS-03 no disponible. Imposible conectar con WS-03. Mensajes no comprensibles", msg)
        self.assertFalse(self.central.stations["WS-03"].get("pending_start"))
        (ok2, msg2), _ = quiet(self.central.request_watering, "FO-01", "WS-01", 10)
        self.assertTrue(ok2, msg2)

    def test_04_recovery_after_restoring_key(self):
        self.break_channel()
        self.restore_channel()
        snap = self.by_id(self.snapshot())
        self.assertIsNone(snap["WS-03"]["channel_error"])
        self.assertTrue(snap["WS-03"]["available_for_watering"])
        listing = fo_listing(list(snap.values()))
        self.assertIn("Admite", fo_row(listing, "WS-03"))
        self.assertNotIn("INCIDENCIA", listing)
        (ok, msg), _ = quiet(self.central.request_watering, "FO-03", "WS-03", 10)
        self.assertTrue(ok, msg)

    def test_05_revocation_k_takes_over_the_incident(self):
        self.break_channel()
        quiet(self.central.revoke_station_keys, "WS-03")
        snap = self.by_id(self.snapshot())
        self.assertEqual(snap["WS-03"]["status"], STATUS_OUT_OF_SERVICE)
        self.assertIsNone(snap["WS-03"]["channel_error"], "La revocación cierra el episodio del canal")
        self.assertFalse(snap["WS-03"]["available_for_watering"])
        row = fo_row(fo_listing(list(snap.values())), "WS-03")
        self.assertIn("FUERA DE SERVICIO", row)
        self.assertNotIn("NO (cifrado)", row)

    def test_06_weather_alert_keeps_priority(self):
        self.break_channel()
        quiet(self.central.handle_weather_alert, "WS-03", "Madrid", -2.37, "Snow", True,
              "Temperatura bajo cero (-2.37ºC)")
        snap = self.by_id(self.snapshot())
        self.assertEqual(snap["WS-03"]["status"], STATUS_OUT_OF_SERVICE)
        self.assertFalse(snap["WS-03"]["available_for_watering"])
        # una WS regando no muestra un aviso de "sin riegos" engañoso: su estado ya lo dice
        with self.central.lock:
            self.central.stations["WS-05"]["status"] = STATUS_WATERING
        snap = self.by_id(self.snapshot())
        self.assertFalse(snap["WS-05"]["available_for_watering"])
        self.assertIsNone(snap["WS-05"]["channel_error"])

    def test_07_api_central_exposes_same_condition(self):
        self.break_channel(frames=5)
        status = self.by_id(self.api("/api/status")["stations"])
        stations = self.by_id(self.api("/api/stations"))
        for view in (status, stations):
            self.assertEqual(view["WS-03"]["status"], STATUS_AVAILABLE)
            self.assertFalse(view["WS-03"]["available_for_watering"])
            self.assertEqual(view["WS-03"]["channel_error"]["count"], 5)
            self.assertTrue(view["WS-01"]["available_for_watering"])
            self.assertIsNone(view["WS-01"]["channel_error"])
        self.restore_channel()
        status = self.by_id(self.api("/api/status")["stations"])
        self.assertTrue(status["WS-03"]["available_for_watering"])
        self.assertIsNone(status["WS-03"]["channel_error"])

    def test_08_central_console_panel_shows_incident(self):
        self.break_channel()
        _, out = quiet(self.central.print_panel)
        self.assertIn("[INCIDENCIA] Imposible conectar con WS-03", out)
        self.assertEqual(out.count("[INCIDENCIA]"), 1)
        self.restore_channel()
        _, out = quiet(self.central.print_panel)
        self.assertNotIn("[INCIDENCIA]", out)

    def test_09_fo_with_previous_central_snapshot(self):
        """Compatibilidad: un snapshot sin los campos nuevos (Central anterior) se lista como antes."""
        old = [{"id": "WS-01", "location": "Zona", "status": STATUS_AVAILABLE, "flow": 0.0, "vol": 0.0,
                "operator": None}]
        self.assertTrue(station_accepts_waterings(old[0]))
        self.assertEqual(station_incident_text(old[0]), "")
        self.assertIn("Admite", fo_row(fo_listing(old), "WS-01"))


@unittest.skipUnless(NODE, "Node no está instalado")
class FrontViewTests(CentralBase):
    def front(self, selected="WS-03", temps=()):
        status = self.api("/api/status")
        return run_front(status["stations"], selected, temps)

    def test_10_front_without_incident(self):
        out = self.front()
        for ws in self.STATIONS:
            self.assertIn(f'fill="{GREEN}"', map_node(out["svg-stations-group"]["html"], ws))
            self.assertIn("▶ Regar", table_row(out["stationsTableBody"]["html"], ws))
        self.assertEqual(out["cnt-available"]["text"], "6")
        self.assertEqual(out["cnt-incident"]["text"], "0")
        self.assertEqual(out["detail-badge"]["text"], STATUS_AVAILABLE)
        self.assertIn("badge-DISPONIBLE", out["detail-badge"]["cls"])
        self.assertNotIn("comprensibles", out["global-banners"]["html"] + out["stationsTableBody"]["html"])

    def test_11_front_shows_incident_everywhere(self):
        self.break_channel(frames=112)
        out = self.front()
        svg, tbody = out["svg-stations-group"]["html"], out["stationsTableBody"]["html"]
        node3 = map_node(svg, "WS-03")
        self.assertIn(f'fill="{YELLOW}"', node3, "WS-03 no debe verse verde en el mapa")
        self.assertIn("🔐", node3)
        row3 = table_row(tbody, "WS-03")
        self.assertIn("badge-INCIDENCIA", row3)
        self.assertIn("No admite nuevos riegos", row3)
        self.assertNotIn("▶ Regar", row3)
        for ws in self.STATIONS:
            if ws != "WS-03":
                self.assertIn(f'fill="{GREEN}"', map_node(svg, ws))
                self.assertIn("▶ Regar", table_row(tbody, ws))
                self.assertNotIn("badge-INCIDENCIA", table_row(tbody, ws))
        self.assertEqual(out["cnt-available"]["text"], "5")
        self.assertEqual(out["cnt-incident"]["text"], "1")
        self.assertIn("SIN NUEVOS RIEGOS", out["detail-badge"]["text"])
        self.assertIn("badge-INCIDENCIA", out["detail-badge"]["cls"])
        self.assertIn("Mensajes no comprensibles", out["detail-alerts"]["html"])
        self.assertIn("WS no disponible para nuevos riegos", out["detail-alerts"]["html"])
        self.assertIn("[WS-03]</strong> Imposible conectar con WS-03. Mensajes no comprensibles (desde las",
                      out["global-banners"]["html"])
        self.assertIn("112 tramas rechazadas). WS no disponible para nuevos riegos.", out["global-banners"]["html"])

    def test_12_front_reflects_recovery(self):
        self.break_channel()
        self.restore_channel()
        out = self.front()
        self.assertIn(f'fill="{GREEN}"', map_node(out["svg-stations-group"]["html"], "WS-03"))
        self.assertIn("▶ Regar", table_row(out["stationsTableBody"]["html"], "WS-03"))
        self.assertEqual(out["cnt-incident"]["text"], "0")
        self.assertEqual(out["detail-badge"]["text"], STATUS_AVAILABLE)

    def test_13_front_revoked_and_weather_states_unchanged(self):
        quiet(self.central.revoke_station_keys, "WS-02")
        quiet(self.central.handle_weather_alert, "WS-04", "Sevilla", 12.34, "Rain", True, "Precipitaciones (lluvia)")
        out = self.front(selected="WS-02")
        svg, tbody = out["svg-stations-group"]["html"], out["stationsTableBody"]["html"]
        for ws in ("WS-02", "WS-04"):
            self.assertIn('fill="#f97316"', map_node(svg, ws))
            self.assertIn("badge-FUERA_DE_SERVICIO", table_row(tbody, ws))
            self.assertNotIn("▶ Regar", table_row(tbody, ws))
        self.assertEqual(out["cnt-incident"]["text"], "0")
        self.assertIn("12.34ºC", table_row(tbody, "WS-04"))

    def test_14_central_dashboard_marks_incident(self):
        with open(CENTRAL_DASHBOARD, encoding="utf-8") as fh:
            html = fh.read()
        self.assertIn("isAvailable && hasChannelErr", html)
        self.assertIn("no admite nuevos riegos", html)


class RealMonitorBadKeyTests(unittest.TestCase):
    """Registry HTTPS, Central TLS y Monitor reales: 'x' (clave alterada) y 'x' (restaurada) se reflejan
    en el snapshot de Kafka y en el listado del FO sin reiniciar nada; después 'k' sigue funcionando."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="wm_incident_real_")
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

    def monitor(self, ws_id):
        mon = WM_WS_M.WSMonitor(
            engine_port=free_port(), central_addr=f"127.0.0.1:{self.central_port}", ws_id=ws_id,
            location="Zona", registry_url=f"https://127.0.0.1:{self.reg_port}", registry_ca=self.reg_cert,
            cred_file=os.path.join(self.tmp, f"{ws_id}.cred"), central_ca=self.central_cert)
        ok, out = quiet(mon.ensure_central_connection)
        self.assertTrue(ok, out)
        with self.central.lock:
            st = self.central.stations[ws_id]
            st["status"], st["engine_ok"] = STATUS_AVAILABLE, True
        return mon

    def test_15_monitor_x_then_x_then_k(self):
        mon3, mon1 = self.monitor("WS-03"), self.monitor("WS-01")
        snap = {s["id"]: s for s in self.central._status_snapshot()}
        self.assertTrue(snap["WS-03"]["available_for_watering"])

        quiet(mon3.toggle_bad_key)                       # 'x': clave alterada
        for _ in range(3):
            ok, _ = quiet(mon3.send_to_central, "PING#WS-03#OK#OK")
            self.assertFalse(ok)
        snapshot = self.central._status_snapshot()
        listing = fo_listing(snapshot)
        self.assertIn("NO (cifrado)", fo_row(listing, "WS-03"))
        self.assertIn("Admite", fo_row(listing, "WS-01"))
        (ok_req, msg), _ = quiet(self.central.request_watering, "FO-03", "WS-03", 10)
        self.assertFalse(ok_req)
        self.assertIn("Mensajes no comprensibles", msg)
        ok1, _ = quiet(mon1.send_to_central, "PING#WS-01#OK#OK")
        self.assertTrue(ok1, "Las demás WS siguen comunicándose")

        quiet(mon3.toggle_bad_key)                       # 'x': clave restaurada
        ok, _ = quiet(mon3.send_to_central, "PING#WS-03#OK#OK")
        self.assertTrue(ok)
        listing = fo_listing(self.central._status_snapshot())
        self.assertIn("Admite", fo_row(listing, "WS-03"))
        self.assertNotIn("INCIDENCIA", listing)

        quiet(self.central.revoke_station_keys, "WS-03")  # Central 'k WS-03'
        self.assertEqual(self.central.stations["WS-03"]["status"], STATUS_OUT_OF_SERVICE)
        _, out = quiet(mon3.reauthenticate)               # Monitor 'k'
        self.assertTrue(wait_until(lambda: not self.central.stations["WS-03"].get("keys_revoked")
                                   and "WS-03" in self.central.station_keys, 10), out)
        # Sin Engine real en la prueba queda en FUGA (NO_ENGINE); el latido con el Engine OK la devuelve
        ok, _ = quiet(mon3.send_to_central, "PING#WS-03#OK#OK")
        self.assertTrue(ok, "La nueva clave simétrica funciona")
        self.assertTrue(wait_until(lambda: self.central.stations["WS-03"]["status"] == STATUS_AVAILABLE, 10))
        snap = {s["id"]: s for s in self.central._status_snapshot()}
        self.assertTrue(snap["WS-03"]["available_for_watering"])
        mon3._close_central_sock()
        mon1._close_central_sock()


# ------------------------------------------------------------------------------
# Problema 2: temperaturas
# ------------------------------------------------------------------------------
class TemperatureTests(CentralBase):
    SAMPLES = [8.82, 12.34, 12.37, 8.8, 0.0, -0.04, -0.01, 0.01, -3.0, 21.05, -12.99, 35.5]

    @staticmethod
    def ow(temp, main="Clear"):
        return {"main": {"temp": temp}, "weather": [{"main": main, "description": "cielo claro"}]}

    def test_16_wm_w_and_front_show_same_value(self):
        wm_w = [WM_W.WeatherControlOffice.format_temp(t) for t in self.SAMPLES]
        self.assertEqual(wm_w[:4], ["8.82", "12.34", "12.37", "8.80"])
        if NODE:
            front = run_front([], "WS-01", self.SAMPLES)["temps"]
            self.assertEqual(front, wm_w)

    def test_17_central_keeps_original_value(self):
        quiet(self.central.handle_weather_alert, "WS-01", "Madrid", 8.8237, "Clear", False, "Clima favorable")
        self.assertEqual(self.central.weather_status["WS-01"]["temp"], 8.8237)
        status = self.api("/api/status")
        self.assertEqual(status["weather_status"]["WS-01"]["temp"], 8.8237)
        station = self.by_id(status["stations"])["WS-01"]
        self.assertEqual(station["weather_info"]["temp"], 8.8237)

    def test_18_freezing_decided_with_original_value_near_zero(self):
        for temp, alert in [(-0.04, True), (-0.01, True), (0.0, False), (0.01, False), (-0.004, True)]:
            w = WM_W.WeatherControlOffice.interpret_openweather("WS-01", "Madrid", self.ow(temp))
            self.assertEqual(w["alert"], alert, temp)
            self.assertEqual(w["temp"], temp, "El valor no se redondea")
        w = WM_W.WeatherControlOffice.interpret_openweather("WS-01", "Madrid", self.ow(-0.04))
        self.assertIn("(-0.04ºC)", w["reason"], "Con 1 decimal se habría mostrado -0.0ºC")

    def test_19_alert_through_api_keeps_precision_and_priority(self):
        quiet(self.central.handle_weather_alert, "WS-02", "Valencia", -0.04, "Clear", True,
              "Temperatura bajo cero (-0.04ºC)")
        self.assertEqual(self.central.stations["WS-02"]["status"], STATUS_OUT_OF_SERVICE)
        self.assertEqual(self.central.weather_alerts["WS-02"]["temp"], -0.04)
        audits = [a for a in self.central.recent_audits if a["action"] == "WEATHER_ALERT"]
        self.assertIn("(-0.04ºC, Clear)", audits[-1]["description"])
        (ok, _), _ = quiet(self.central.request_watering, "FO-01", "WS-02", 5)
        self.assertFalse(ok)

    def test_20_wm_w_status_menu_two_decimals(self):
        cities = os.path.join(self.tmp, "ciudades.json")
        with open(cities, "w", encoding="utf-8") as fh:
            json.dump({"WS-01": "Madrid", "WS-02": "Sevilla", "WS-03": "Valencia"}, fh)
        w = WM_W.WeatherControlOffice("http://127.0.0.1:1", cities_file=cities, api_key="", weather_token="x")
        w.weather_state = {"WS-01": {"temp": 8.82, "condition": "Clear", "alert": False, "reason": "Clima favorable"},
                           "WS-02": {"temp": 12.3, "condition": "Clear", "alert": False, "reason": "Clima favorable"}}
        with patch.object(sys, "stdin", io.StringIO("s\n")), patch.object(WM_W.time, "sleep", lambda *_: None), \
                patch.object(w, "_install_menu_redraw", lambda: None):
            _, out = quiet(w.run_cli_menu)   # termina al agotarse la entrada (como un EOF)
        self.assertIn("Temp: 8.82ºC", out)
        self.assertIn("Temp: 12.30ºC", out)
        self.assertEqual(sorted(w.cities.values()), ["Madrid", "Sevilla", "Valencia"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
