#!/usr/bin/env python3
"""
Pruebas de las tres mejoras de WaterManagement Release 2:
  1. Separación clara entre ubicación física (--loc) de las WS y ciudad meteorológica de WM_W.
  2. Orden uniforme de mensajes (más recientes arriba, más antiguos abajo) en todos los paneles,
     incluyendo tras recibir nuevos eventos y tras recargar la página.
  3. Conservación permanente del historial de riegos en SQLite con volumen elevado (1.200+ riegos),
     tras reinicio de Central y con paginación en API_Central y el Front.

Tipo de prueba: REAL para SQLite, API_Central HTTP, Front Node.js (front/server.js) y JS real
de front/public/index.html ejecutado en Node. Kafka simulado en Central.
"""

import json
import os
import re
import secrets
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from unittest.mock import patch

ROOT_DIR = os.path.dirname(os.path.abspath(__file__))
FRONT_HTML = os.path.join(ROOT_DIR, "front", "public", "index.html")
for p in (ROOT_DIR, os.path.join(ROOT_DIR, "WM_Central")):
    if p not in sys.path:
        sys.path.insert(0, p)

import WM_Central
from common import STATUS_AVAILABLE, STATUS_OUT_OF_SERVICE
from wm_crypto import generate_symmetric_key

NODE = shutil.which("node")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http_get_json(url: str):
    with urllib.request.urlopen(url, timeout=5) as resp:
        return resp.status, dict(resp.headers.items()), json.loads(resp.read().decode("utf-8"))


class BaseCentralFrontTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wm_hist_ui_")
        self.db_path = os.path.join(self.tmp, "central.db")
        self.procs = []
        self.centrals = []
        self.admin_token = secrets.token_urlsafe(16)
        self.weather_token = secrets.token_urlsafe(16)
        self.env_patch = patch.dict(os.environ, {
            "WM_ADMIN_TOKEN": self.admin_token,
            "WM_WEATHER_TOKEN": self.weather_token,
        })
        self.env_patch.start()
        self.patches = [
            patch.object(WM_Central, "ensure_topics", lambda *a, **k: None),
            patch.object(WM_Central, "make_producer", lambda *a, **k: "FAKE"),
            patch.object(WM_Central, "send_kafka", lambda *a, **k: True),
        ]
        for p in self.patches:
            p.start()

    def tearDown(self):
        for proc in self.procs:
            proc.terminate()
            try:
                proc.wait(5)
            except Exception:
                proc.kill()
        for c in self.centrals:
            c.running = False
            if getattr(c, "_web_server", None) is not None:
                c._web_server.shutdown()
                c._web_server.server_close()
        for p in reversed(self.patches):
            p.stop()
        self.env_patch.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _wait_url(self, url: str, timeout: float = 8.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(url, timeout=1):
                    return
            except urllib.error.HTTPError:
                return
            except Exception:
                time.sleep(0.05)
        self.fail(f"No responde {url}")

    def start_central(self):
        port = free_port()
        c = WM_Central.WMCentral(
            socket_port=0, kafka_bootstrap="fake:9092", web_port=port, db_path=self.db_path
        )
        self.centrals.append(c)
        threading.Thread(target=c.run_web_server, daemon=True).start()
        base = f"http://127.0.0.1:{port}"
        self._wait_url(base + "/api/status")
        return c, base

    def stop_central(self, c):
        c.running = False
        if getattr(c, "_web_server", None) is not None:
            c._web_server.shutdown()
            c._web_server.server_close()
            c._web_server = None

    def start_front(self, central_url: str) -> str:
        port = free_port()
        env = {k: v for k, v in os.environ.items() if k not in ("WM_ADMIN_TOKEN", "WM_WEATHER_TOKEN")}
        proc = subprocess.Popen(
            [NODE, os.path.join(ROOT_DIR, "front", "server.js"), str(port), central_url],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        self.procs.append(proc)
        base = f"http://127.0.0.1:{port}"
        self._wait_url(base + "/config.js")
        return base

    def seed_waterings(self, central, count: int, start_seq: int = 1):
        """Inserta `count` riegos persistentes directamente en SQLite mediante _record_watering_history."""
        for idx in range(start_seq, start_seq + count):
            ws = f"WS-{(idx % 5) + 1:02d}"
            op = f"FO-{(idx % 5) + 1:02d}"
            inserted = central._record_watering_history(
                ws, op,
                f"2026-12-07T10:{(idx // 60) % 60:02d}:{idx % 60:02d}",
                f"2026-12-07T10:{((idx + 5) // 60) % 60:02d}:{(idx + 5) % 60:02d}",
                round(1.0 + (idx % 20) * 0.25, 2),
                10,
                "TIME",
                transaction_id=f"TX-BULK-{idx:05d}",
            )
            self.assertTrue(inserted, f"No se insertó el riego {idx}")


class HistoryPersistenceAndPaginationTests(BaseCentralFrontTest):
    def test_01_high_volume_persistence_pagination_and_restart(self):
        central, central_url = self.start_central()
        total_initial = 1200
        self.seed_waterings(central, total_initial, start_seq=1)

        # 1. Confirmar en SQLite que los 1.200 riegos están guardados sin límite ni borrado
        with sqlite3.connect(self.db_path) as db:
            db_count = db.execute("SELECT COUNT(*) FROM watering_history").fetchone()[0]
            min_id, max_id = db.execute("SELECT MIN(id), MAX(id) FROM watering_history").fetchone()
        self.assertEqual(db_count, total_initial)
        self.assertEqual((min_id, max_id), (1, total_initial))

        # 2. GET /api/history (modo lista compatible) devuelve TODOS los 1.200 registros en orden DESC
        code, headers, full_list = http_get_json(central_url + "/api/history")
        self.assertEqual(code, 200)
        self.assertEqual(headers.get("X-Total-Count"), str(total_initial))
        self.assertEqual(len(full_list), total_initial)
        self.assertEqual(full_list[0]["id"], total_initial, "El riego más reciente debe ir primero")
        self.assertEqual(full_list[-1]["id"], 1, "El riego más antiguo debe seguir accesible al final")

        # 3. GET /api/history paginado: primera página, intermedia y última página (registro #1)
        code, _, p1 = http_get_json(central_url + "/api/history?page=1&page_size=25")
        self.assertEqual(code, 200)
        self.assertEqual(p1["total"], total_initial)
        self.assertEqual(p1["total_pages"], 48)
        self.assertEqual(p1["page"], 1)
        self.assertFalse(p1["has_prev"])
        self.assertTrue(p1["has_next"])
        self.assertEqual([r["id"] for r in p1["items"]], list(range(1200, 1175, -1)))

        code, _, p24 = http_get_json(central_url + "/api/history?page=24&page_size=25")
        self.assertEqual(code, 200)
        self.assertTrue(p24["has_prev"] and p24["has_next"])
        self.assertEqual(len(p24["items"]), 25)
        self.assertEqual(p24["items"][0]["id"], 1200 - 23 * 25)

        code, _, p48 = http_get_json(central_url + "/api/history?page=48&page_size=25")
        self.assertEqual(code, 200)
        self.assertTrue(p48["has_prev"])
        self.assertFalse(p48["has_next"])
        self.assertEqual([r["id"] for r in p48["items"]], list(range(25, 0, -1)))

        # 4. Reiniciar Central sobre la misma BD SQLite: no se pierde ni un solo registro
        self.stop_central(central)
        central2, central_url2 = self.start_central()
        # Añadir 50 riegos más y disparar múltiples refrescos de /api/status
        self.seed_waterings(central2, 50, start_seq=total_initial + 1)
        for _ in range(5):
            http_get_json(central_url2 + "/api/status")

        total_after = total_initial + 50
        code, _, p_last = http_get_json(central_url2 + "/api/history?page=50&page_size=25")
        self.assertEqual(code, 200)
        self.assertEqual(p_last["total"], total_after)
        self.assertEqual(p_last["total_pages"], 50)
        self.assertEqual(p_last["items"][-1]["id"], 1, "Tras reiniciar y añadir más riegos, el #1 persiste")

        # 5. También a través del proxy Node.js del Front (si Node está instalado)
        if NODE:
            front_url = self.start_front(central_url2)
            code, _, fp = http_get_json(front_url + "/api/history?page=50&page_size=25")
            self.assertEqual(code, 200)
            self.assertEqual(fp["total"], total_after)
            self.assertEqual(fp["items"][-1]["id"], 1)
            code, _, fp_all = http_get_json(front_url + "/api/history?page=1&page_size=all")
            self.assertEqual(code, 200)
            self.assertEqual(len(fp_all["items"]), total_after)


@unittest.skipUnless(NODE, "Node.js no está instalado")
class FrontLocationOrderAndPaginationTests(BaseCentralFrontTest):
    def test_02_front_locations_message_order_and_pagination(self):
        central, central_url = self.start_central()

        # Configurar 3 estaciones con ubicaciones físicas distintas y ciudades WM_W distintas/ausentes:
        #   WS-01: --loc "Madrid Centro", WM_W ciudad "Madrid" (clima favorable)
        #   WS-02: --loc "River Park Sur", WM_W ciudad "Seville" (alerta helada)
        #   WS-03: --loc "Riverside Gardens", SIN ciudad ni datos en WM_W
        with central.lock:
            central.stations["WS-01"].update(location="Madrid Centro", status=STATUS_AVAILABLE, engine_ok=True)
            central.station_keys["WS-01"] = generate_symmetric_key()
            central.weather_status["WS-01"] = {
                "city": "Madrid", "temp": 19.5, "condition": "Clear", "alert": False,
                "reason": "Clima favorable", "timestamp": "12:00:01"
            }

            central.stations["WS-02"].update(location="River Park Sur", status=STATUS_OUT_OF_SERVICE, engine_ok=True)
            central.station_keys["WS-02"] = generate_symmetric_key()
            alert_ws2 = {
                "city": "Seville", "temp": -2.0, "condition": "Snow", "alert": True,
                "reason": "Temperatura bajo cero (-2.0ºC)", "timestamp": "12:00:02"
            }
            central.weather_status["WS-02"] = dict(alert_ws2)
            central.weather_alerts["WS-02"] = dict(alert_ws2)

            central.stations["WS-03"].update(location="Riverside Gardens", status=STATUS_AVAILABLE, engine_ok=True)
            central.station_keys["WS-03"] = generate_symmetric_key()

        # Eventos secuenciales (más antiguo -> más reciente) para comprobar orden en TODOS los paneles
        central.log("ERROR: LOG-OLD-1 primer incidente", "WS-01")
        central.log("ERROR: LOG-MID-2 segundo incidente", "WS-02")
        central.log("ERROR: LOG-NEW-3 tercer incidente", "WS-03")

        central.audit_event("WS-01", "10.0.0.1", "WEATHER_NORMAL", "AUD-OLD-1 clima normal en Madrid")
        central.audit_event("WS-02", "10.0.0.2", "WEATHER_ALERT", "AUD-MID-2 alerta en Seville")
        central.audit_event("WS-03", "10.0.0.3", "INTEGRITY_FAIL", "AUD-NEW-3 fallo de canal")

        # 60 riegos en BD (para verificar paginación en Front: 25 por página -> 3 páginas)
        self.seed_waterings(central, 60, start_seq=1)

        front_url = self.start_front(central_url)

        with open(FRONT_HTML, encoding="utf-8") as f:
            html = f.read()
        html_ids = sorted(set(re.findall(r'\bid="([^"]+)"', html)))
        js = "\n".join(re.findall(r"<script>(.*?)</script>", html, re.S))

        # Verificar que todos los IDs de JS existen en HTML
        js_ids = set(re.findall(r"getElementById\(['\"]([^'\"]+)['\"]\)", js))
        self.assertEqual(js_ids - set(html_ids), set(), "IDs faltantes en index.html")

        # Ejecutar el JS REAL del Front contra el proxy real Node.js (con fetch nativo de Node 18+/20+)
        harness = os.path.join(self.tmp, "front_dom_harness.js")
        node_code = f"""
const BASE = {front_url!r};
const IDS = {html_ids!r};

function makeEl(id) {{
  const classes = new Set(id === 'tab-audit' ? ['active'] : []);
  return {{
    id,
    innerHTML: '',
    innerText: '',
    textContent: '',
    value: id === 'historyPageSize' ? '25' : (id === 'detail-duration' ? '10' : ''),
    disabled: false,
    style: {{}},
    dataset: {{}},
    children: [],
    scrollTop: 0,
    scrollHeight: 100,
    clientHeight: 100,
    className: '',
    addEventListener() {{}},
    getBoundingClientRect() {{ return {{ top: 0, bottom: 10 }}; }},
    getClientRects() {{ return [{{ top: 0 }}]; }},
    classList: {{
      add(c) {{ classes.add(c); }},
      remove(c) {{ classes.delete(c); }},
      toggle(c, force) {{ if (force === undefined) {{ if (classes.has(c)) classes.delete(c); else classes.add(c); }} else if (force) classes.add(c); else classes.delete(c); }},
      contains(c) {{ return classes.has(c); }}
    }},
    getAttribute() {{ return ''; }}
  }};
}}

const elements = Object.fromEntries(IDS.map(id => [id, makeEl(id)]));
global.window = {{ API_CENTRAL_URL: BASE, CENTRAL_BACKEND_TARGET: {central_url!r} }};
global.document = {{
  getElementById: (id) => elements[id] || null,
  querySelectorAll: () => [],
  scrollingElement: {{ scrollTop: 0 }},
  documentElement: {{ scrollTop: 0 }}
}};
global.sessionStorage = {{ getItem: () => '', setItem: () => {{}}, removeItem: () => {{}} }};
const realSetTimeout = global.setTimeout;
global.setInterval = () => 1;
global.setTimeout = () => 1;
global.alert = () => {{}};
global.confirm = () => true;
global.prompt = () => null;

{js}

function assertOrder(name, text, first, second) {{
  const i1 = text.indexOf(first);
  const i2 = text.indexOf(second);
  if (i1 === -1 || i2 === -1) throw new Error(name + ': falta "' + first + '" o "' + second + '"');
  if (i1 >= i2) throw new Error(name + ': orden incorrecto (se esperaba "' + first + '" antes que "' + second + '")');
}}

(async () => {{
  await fetchOperators();
  await fetchStatus();
  await fetchAuditLog();
  await fetchHistory(true);

  // ---- 1. Ubicación física (--loc) vs Ciudad WM_W (OpenWeather) ----
  const wGrid = elements['weatherGrid'].innerHTML;
  // WS-01 y WS-02 muestran ambos conceptos claramente
  if (!wGrid.includes('Madrid Centro') || !wGrid.includes('Madrid')) throw new Error('WS-01 debe mostrar ubicación y ciudad WM_W');
  if (!wGrid.includes('River Park Sur') || !wGrid.includes('Seville')) throw new Error('WS-02 debe mostrar ubicación y ciudad WM_W');
  // WS-03 NO tiene datos de WM_W: debe mostrar Riverside Gardens en ubicación y "Sin asignar en WM_W" / "Sin datos de WM_W"
  const ws3Card = wGrid.split("focusStationOnMap('WS-03')")[1] || '';
  if (!ws3Card.includes('Riverside Gardens')) throw new Error('WS-03 debe mostrar su ubicación física Riverside Gardens');
  if (!ws3Card.includes('Sin asignar en WM_W') || !ws3Card.includes('Sin datos de WM_W')) {{
    throw new Error('WS-03 sin datos de WM_W no debe sustituir ubicación por ciudad ni inventar Clima OK');
  }}
  if (ws3Card.includes('Clima OK')) throw new Error('WS-03 sin datos de WM_W no debe mostrar Clima OK');

  // Ficha de detalle de WS-03: no sustituye ubicación por ciudad
  selectStation('WS-03');
  if (!elements['detail-loc'].innerText.includes('Riverside Gardens')) throw new Error('detail-loc WS-03 incorrecto');
  if (!elements['detail-weather-city'].innerHTML.includes('Sin asignar en WM_W')) throw new Error('detail-weather-city WS-03 incorrecto');
  if (!elements['detail-weather'].innerHTML.includes('Sin datos de WM_W')) throw new Error('detail-weather WS-03 incorrecto');

  // Ficha de detalle de WS-02: ubicación "River Park Sur" separada de ciudad "Seville"
  selectStation('WS-02');
  if (!elements['detail-loc'].innerText.includes('River Park Sur')) throw new Error('detail-loc WS-02 incorrecto');
  if (!elements['detail-weather-city'].innerHTML.includes('Seville')) throw new Error('detail-weather-city WS-02 incorrecto');

  // Tabla de estaciones separa ambas columnas
  const stTable = elements['stationsTableBody'].innerHTML;
  if (!stTable.includes('Madrid Centro') || !stTable.includes('🌍 Madrid') || !stTable.includes('Sin asignar en WM_W')) {{
    throw new Error('Tabla de estaciones no separa ubicación física y ciudad WM_W');
  }}

  // ---- 2. Orden uniforme: más recientes ARRIBA, más antiguos ABAJO ----
  assertOrder('logBox', elements['logBox'].innerHTML, 'LOG-NEW-3', 'LOG-OLD-1');
  assertOrder('events-feed', elements['events-feed'].innerHTML, 'LOG-NEW-3', 'LOG-OLD-1');
  assertOrder('errorsBox', elements['errorsBox'].innerHTML, 'LOG-NEW-3', 'LOG-OLD-1');
  assertOrder('weatherMessagesBox', elements['weatherMessagesBox'].innerHTML, 'AUD-MID-2', 'AUD-OLD-1');
  assertOrder('auditTableBody', elements['auditTableBody'].innerHTML, 'AUD-NEW-3', 'AUD-OLD-1');
  assertOrder('historyTableBody', elements['historyTableBody'].innerHTML, '#60<', '#36<');

  // ---- 3. Paginación del historial en el Front ----
  if (!elements['historySummary'].innerText.includes('de 60 riegos')) {{
    throw new Error('historySummary no indica el total de 60: ' + elements['historySummary'].innerText);
  }}
  if (elements['historyPageLabel'].innerText !== 'Página 1 / 3') {{
    throw new Error('historyPageLabel esperado Página 1 / 3, obtenido: ' + elements['historyPageLabel'].innerText);
  }}
  // Ir a la página 3 (la última): debe contener el riego #1 (el más antiguo)
  historyGoPage(3);
  await new Promise(r => realSetTimeout(r, 200));
  if (!elements['historyTableBody'].innerHTML.includes('#1<')) {{
    throw new Error('Página 3 no muestra el registro más antiguo #1');
  }}
  assertOrder('historyPage3', elements['historyTableBody'].innerHTML, '#10<', '#1<');
  // Un refresco automático mientras el usuario está en la página 3 NO le saca de la página 3 ni borra registros
  elements['tab-hist'].classList.add('active');
  await fetchHistory();
  if (historyPage !== 3 || !elements['historyTableBody'].innerHTML.includes('#1<')) {{
    throw new Error('Refresco automático rompió la página 3 del historial');
  }}

  console.log('FRONT_OK');
}})().catch(e => {{ console.error(e); process.exit(1); }});
"""
        with open(harness, "w", encoding="utf-8") as f:
            f.write(node_code)

        res = subprocess.run([NODE, harness], capture_output=True, text=True, timeout=20)
        self.assertEqual(res.returncode, 0, res.stderr + "\n" + res.stdout)
        self.assertIn("FRONT_OK", res.stdout)

        # Añadir nuevos eventos + nuevo riego (#61) y simular una "recarga de página" (nuevo arranque JS)
        central.log("ERROR: LOG-LATEST-4 tras recarga", "WS-01")
        central.audit_event("WS-01", "10.0.0.9", "INTEGRITY_FAIL", "AUD-LATEST-4 tras recarga")
        self.seed_waterings(central, 1, start_seq=61)

        reload_harness = os.path.join(self.tmp, "front_reload_harness.js")
        reload_code = node_code.replace(
            "assertOrder('logBox', elements['logBox'].innerHTML, 'LOG-NEW-3', 'LOG-OLD-1');",
            "assertOrder('logBox', elements['logBox'].innerHTML, 'LOG-LATEST-4', 'LOG-NEW-3');",
        ).replace(
            "assertOrder('events-feed', elements['events-feed'].innerHTML, 'LOG-NEW-3', 'LOG-OLD-1');",
            "assertOrder('events-feed', elements['events-feed'].innerHTML, 'LOG-LATEST-4', 'LOG-NEW-3');",
        ).replace(
            "assertOrder('errorsBox', elements['errorsBox'].innerHTML, 'LOG-NEW-3', 'LOG-OLD-1');",
            "assertOrder('errorsBox', elements['errorsBox'].innerHTML, 'LOG-LATEST-4', 'LOG-NEW-3');",
        ).replace(
            "assertOrder('auditTableBody', elements['auditTableBody'].innerHTML, 'AUD-NEW-3', 'AUD-OLD-1');",
            "assertOrder('auditTableBody', elements['auditTableBody'].innerHTML, 'AUD-LATEST-4', 'AUD-NEW-3');",
        ).replace(
            "assertOrder('historyTableBody', elements['historyTableBody'].innerHTML, '#60<', '#36<');",
            "assertOrder('historyTableBody', elements['historyTableBody'].innerHTML, '#61<', '#37<');",
        ).replace(
            "includes('de 60 riegos')",
            "includes('de 61 riegos')",
        )
        with open(reload_harness, "w", encoding="utf-8") as f:
            f.write(reload_code)

        res2 = subprocess.run([NODE, reload_harness], capture_output=True, text=True, timeout=20)
        self.assertEqual(res2.returncode, 0, res2.stderr + "\n" + res2.stdout)
        self.assertIn("FRONT_OK", res2.stdout)

    def test_03_pagination_edge_cases_and_no_excessive_queries(self):
        """Comprueba 0 registros, 1 sola página, nuevos riegos durante navegación y ausencia de consultas excesivas."""
        central, central_url = self.start_central()
        front_url = self.start_front(central_url)

        with open(FRONT_HTML, encoding="utf-8") as f:
            html = f.read()
        html_ids = sorted(set(re.findall(r'\bid="([^"]+)"', html)))
        js = "\n".join(re.findall(r"<script>(.*?)</script>", html, re.S))

        # 1. API con 0 registros
        code, _, empty = http_get_json(front_url + "/api/history?page=1&page_size=25")
        self.assertEqual(code, 200)
        self.assertEqual(empty, {
            "items": [], "total": 0, "page": 1, "page_size": 25,
            "total_pages": 1, "has_prev": False, "has_next": False,
        })
        code, _, empty_list = http_get_json(front_url + "/api/history")
        self.assertEqual((code, empty_list), (200, []))

        def run_node_check(check_body: str):
            harness = os.path.join(self.tmp, "edge_harness.js")
            code_js = f"""
const BASE = {front_url!r};
const IDS = {html_ids!r};
const fetchedUrls = [];
const origFetch = global.fetch;
global.fetch = async (url, opts) => {{
  fetchedUrls.push(String(url));
  return origFetch(url, opts);
}};
function makeEl(id) {{
  const classes = new Set(id === 'tab-map' ? ['active'] : []);
  return {{
    id, innerHTML: '', innerText: '', textContent: '', value: id === 'historyPageSize' ? '25' : '',
    disabled: false, style: {{}}, dataset: {{}}, children: [], scrollTop: 0, scrollHeight: 100, clientHeight: 100,
    className: '', addEventListener() {{}}, getBoundingClientRect() {{ return {{ top: 0, bottom: 10 }}; }},
    getClientRects() {{ return [{{ top: 0 }}]; }},
    classList: {{
      add(c) {{ classes.add(c); }}, remove(c) {{ classes.delete(c); }},
      toggle(c, f) {{ if (f === undefined) {{ if (classes.has(c)) classes.delete(c); else classes.add(c); }} else if (f) classes.add(c); else classes.delete(c); }},
      contains(c) {{ return classes.has(c); }}
    }},
    getAttribute() {{ return ''; }}
  }};
}}
const elements = Object.fromEntries(IDS.map(id => [id, makeEl(id)]));
global.window = {{ API_CENTRAL_URL: BASE, CENTRAL_BACKEND_TARGET: {central_url!r} }};
global.document = {{
  getElementById: (id) => elements[id] || null,
  querySelectorAll: () => [],
  scrollingElement: {{ scrollTop: 0 }}, documentElement: {{ scrollTop: 0 }}
}};
global.sessionStorage = {{ getItem: () => '', setItem: () => {{}}, removeItem: () => {{}} }};
const realSetTimeout = global.setTimeout;
global.setInterval = () => 1;
global.setTimeout = () => 1;
global.alert = () => {{}};
global.confirm = () => true;
global.prompt = () => null;
{js}
(async () => {{
{check_body}
  console.log('EDGE_OK');
}})().catch(e => {{ console.error(e); process.exit(1); }});
"""
            with open(harness, "w", encoding="utf-8") as fh:
                fh.write(code_js)
            r = subprocess.run([NODE, harness], capture_output=True, text=True, timeout=20)
            self.assertEqual(r.returncode, 0, r.stderr + "\n" + r.stdout)
            self.assertIn("EDGE_OK", r.stdout)

        # Caso A: 0 registros + tab-hist inactiva => 0 consultas en polling, y al abrir tab-hist 1 sola paginada
        run_node_check("""
  // Al arrancar en tab-map (tab-hist oculta), el polling NO consulta /api/history
  fetchedUrls.length = 0;
  for (let i = 0; i < 5; i++) await fetchHistory();
  if (fetchedUrls.some(u => u.includes('/api/history'))) {
    throw new Error('fetchHistory consultó /api/history con la pestaña oculta: ' + fetchedUrls.join(','));
  }
  // Al abrir tab-hist se realiza 1 consulta paginada y se deshabilitan todos los botones
  elements['tab-hist'].classList.add('active');
  await fetchHistory(true);
  const histCalls = fetchedUrls.filter(u => u.includes('/api/history'));
  if (histCalls.length !== 1 || !histCalls[0].includes('page=1&page_size=25')) {
    throw new Error('Consulta esperada paginada única, obtenido: ' + JSON.stringify(histCalls));
  }
  if (!elements['historySummary'].innerText.includes('0 riegos')) throw new Error('Resumen vacío incorrecto');
  if (elements['historyPageLabel'].innerText !== 'Página 1 / 1') throw new Error('Etiqueta página vacía incorrecta');
  if (!elements['btnHistFirst'].disabled || !elements['btnHistPrev'].disabled ||
      !elements['btnHistNext'].disabled || !elements['btnHistLast'].disabled) {
    throw new Error('Todos los botones deben estar deshabilitados con 0 registros');
  }
  if (!elements['historyTableBody'].innerHTML.includes('No hay riegos archivados')) {
    throw new Error('Mensaje vacío ausente');
  }
""")

        # Caso B: 1 sola página (10 registros con page_size=25)
        self.seed_waterings(central, 10, start_seq=1)
        run_node_check("""
  elements['tab-hist'].classList.add('active');
  await fetchHistory(true);
  if (!elements['historySummary'].innerText.includes('Mostrando 1–10 de 10 riegos')) {
    throw new Error('Resumen de 1 página incorrecto: ' + elements['historySummary'].innerText);
  }
  if (elements['historyPageLabel'].innerText !== 'Página 1 / 1') throw new Error('Debe ser Página 1 / 1');
  if (!elements['btnHistFirst'].disabled || !elements['btnHistPrev'].disabled ||
      !elements['btnHistNext'].disabled || !elements['btnHistLast'].disabled) {
    throw new Error('Botones deben estar deshabilitados con 1 sola página');
  }
  const h = elements['historyTableBody'].innerHTML;
  if (h.indexOf('#10<') >= h.indexOf('#1<') || h.indexOf('#10<') === -1) {
    throw new Error('Orden incorrecto en 1 sola página');
  }
""")

        # Caso C: 50 registros (2 páginas); usuario navega a página 2; luego llegan 5 riegos nuevos (#51..#55 -> 3 páginas)
        self.seed_waterings(central, 40, start_seq=11)  # total = 50 (2 páginas de 25)
        # Verificar paso 1 (en página 2 de 2, sin siguiente) y luego añadir 5 registros en vivo desde Python
        code, _, p2_before = http_get_json(front_url + "/api/history?page=2&page_size=25")
        self.assertEqual((code, p2_before["total"], p2_before["total_pages"], p2_before["has_next"]), (200, 50, 2, False))
        self.assertEqual(p2_before["items"][-1]["id"], 1)

        # Ahora añadimos 5 riegos nuevos (total = 55 -> 3 páginas) mientras el usuario estaba en página 2
        self.seed_waterings(central, 5, start_seq=51)
        run_node_check(r"""
  elements['tab-hist'].classList.add('active');
  // Simulamos que el usuario ya estaba en página 2 con 2 páginas totales
  historyPage = 2;
  historyTotalPages = 2;
  fetchedUrls.length = 0;
  await fetchHistory();
  // Debe seguir en página 2, actualizar total a 55 y total_pages a 3, y HABILITAR Siguiente/Última
  if (historyPage !== 2 || historyTotal !== 55 || historyTotalPages !== 3) {
    throw new Error('Estado tras nuevos riegos incorrecto: ' + JSON.stringify({historyPage, historyTotal, historyTotalPages}));
  }
  if (elements['historyPageLabel'].innerText !== 'Página 2 / 3') {
    throw new Error('Etiqueta esperada Página 2 / 3, obtenida: ' + elements['historyPageLabel'].innerText);
  }
  if (elements['btnHistNext'].disabled || elements['btnHistLast'].disabled ||
      elements['btnHistPrev'].disabled || elements['btnHistFirst'].disabled) {
    throw new Error('En página 2 / 3 todos los botones deben estar habilitados');
  }
  // Navegar a página 3 para confirmar que el riego #1 sigue ahí
  await historyGoPage(3);
  if (!elements['historyTableBody'].innerHTML.includes('#1<')) {
    throw new Error('Página 3 no contiene el registro #1 tras nuevos riegos');
  }
  // Verificar que NINGUNA llamada del Front pidió historial completo sin paginar
  const histCalls = fetchedUrls.filter(u => u.includes('/api/history'));
  for (const u of histCalls) {
    if (!/page=\d+&page_size=\d+/.test(u)) {
      throw new Error('El Front hizo una consulta no paginada: ' + u);
    }
  }
""")


if __name__ == "__main__":
    unittest.main(verbosity=2)
