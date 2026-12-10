"""Clasificación visual de eventos del Front (front/public/index.html).

Ejecuta con Node la función classifyEvent EXACTA del Front (extraída entre sus marcadores) sobre
mensajes reales de Central, WM_Registry, WM_W/OpenWeather y API_Central, y comprueba que:
  - las incidencias (errores, fugas, desconexiones, denegaciones) se clasifican como 'err';
  - las recuperaciones y la vuelta a DISPONIBLE se clasifican como 'ok' (verde);
  - los avisos degradados como 'warn' y los mensajes informativos como 'info' (neutros);
  - se tiene en cuenta la frase completa ("fuga RESUELTA", "FUGA -> DISPONIBLE"), no palabras sueltas.
Además verifica que todas las vistas usan el clasificador. Se omite si Node no está instalado.

Uso: python3 test_front_events.py
"""
import json
import os
import re
import shutil
import subprocess
import unittest

ROOT = os.path.dirname(os.path.abspath(__file__))
INDEX = os.path.join(ROOT, "front", "public", "index.html")
CENTRAL = os.path.join(ROOT, "WM_Central", "WM_Central.py")
NODE = shutil.which("node")


def read_text(path):
    with open(path, encoding="utf-8") as fh:
        return fh.read()


def classifier_source():
    html = read_text(INDEX)
    m = re.search(r"// @@CLASSIFY_EVENT_BEGIN@@\n(.*?)// @@CLASSIFY_EVENT_END@@", html, re.S)
    if not m:
        raise AssertionError("No se encuentran los marcadores de classifyEvent en index.html")
    return m.group(1)


def classify_all(cases):
    """cases: lista de (texto, accion). Devuelve la lista de clases calculadas por el Front."""
    script = classifier_source() + (
        "\nconst cases = JSON.parse(require('fs').readFileSync(0, 'utf8'));"
        "\nprocess.stdout.write(JSON.stringify(cases.map(([t, a]) => classifyEvent(t, a))));\n"
    )
    proc = subprocess.run([NODE, "-e", script], input=json.dumps(cases), capture_output=True,
                          text=True, timeout=30)
    if proc.returncode != 0:
        raise AssertionError(f"Node falló: {proc.stderr}")
    return json.loads(proc.stdout)


# (texto, acción de auditoría o "", clase esperada)
LOG_CASES = [
    # --- Recuperaciones de estaciones WS (antes salían en rojo por contener "fuga"/"avería") ---
    ("Avería de fuga RESUELTA. Estación disponible de nuevo.", "", "ok"),
    ("Avería de fuga RESUELTA. Estado final del riego previo: 3.20 L en 8 s (Op: FO-01). "
     "Estación disponible de nuevo.", "", "ok"),
    ("Engine operativo confirmado. Estación disponible de nuevo.", "", "ok"),
    ("Estado cambiado: FUGA -> DISPONIBLE", "", "ok"),
    ("Estado cambiado: DESCONECTADA -> DISPONIBLE", "", "ok"),
    ("Activada y en servicio (DISPONIBLE): Monitor y Engine operativos", "", "ok"),
    ("Comunicación segura con WS-03 RESTAURADA: nueva clave simétrica tras re-autenticación.", "", "ok"),
    ("Comunicación segura con WS-03 RESTAURADA: mensajes descifrados correctamente con la clave vigente.", "", "ok"),
    ("Estación WS-02 conectada y AUTENTICADA: estado DISPONIBLE. Clave simétrica única asignada.", "", "ok"),
    # --- Recuperaciones de OpenWeather / WM_W / clima ---
    ("Conexión con OpenWeather restaurada para Madrid.", "", "ok"),
    ("WM_W vuelve a enviar información meteorológica a Central.", "", "ok"),
    ("Clima favorable restaurado para WS-01 (Madrid). Alerta cancelada.", "", "ok"),
    ("Alerta cancelada durante el riego: al terminar, la estación seguirá en servicio", "", "ok"),
    # --- Recuperaciones de WM_Registry y API_Central ---
    ("WM_Registry accesible de nuevo: estado de registro de las WS actualizado.", "", "ok"),
    ("API_Central RESTAURADA tras la caída: el Front y WM_W pueden reconectar.", "", "ok"),
    ("API_Central RESTAURADA (api on) en el puerto 8081.", "", "ok"),
    # --- Recuperación que NO devuelve el servicio: aviso, no éxito ni error ---
    ("Clima favorable, pero la estación sigue FUERA DE SERVICIO por bloqueo de CENTRAL", "", "warn"),
    ("Clima favorable, pero la estación no tiene clave vigente: sigue FUERA DE SERVICIO", "", "warn"),
    ("Engine operativo detectado; la estación se mantiene en FUERA DE SERVICIO hasta orden de activación", "", "warn"),
    ("Engine operativo detectado; la estación se mantiene en FUERA DE SERVICIO hasta que se cancele la alerta "
     "climática", "", "warn"),
    ("Avería resuelta, pero sigue la alerta climática: la estación queda FUERA DE SERVICIO", "", "warn"),
    ("Avería de fuga RESUELTA. Sigue FUERA DE SERVICIO por alerta climática.", "", "warn"),
    # --- Incidencias: fugas, averías, desconexiones, errores ---
    ("¡AVERÍA / FUGA DETECTADA! (Fuga de agua en la válvula)", "", "err"),
    ("Estación pasa a FUGA: Engine no responde", "", "err"),
    ("Estado cambiado: DISPONIBLE -> FUGA", "", "err"),
    ("Estado cambiado: REGANDO -> DESCONECTADA", "", "err"),
    ("Conexión de socket cerrada: estación DESCONECTADA", "", "err"),
    ("No se puede activar WS-01 a DISPONIBLE: se mantiene en FUGA (Engine KO)", "", "err"),
    ("No puede pasar a DISPONIBLE: pasa a FUGA (Engine KO)", "", "err"),
    ("No puede mantenerse DISPONIBLE: pasa a FUGA (Engine KO)", "", "err"),
    ("Incidencia reportada (Fuga); se mantiene en FUERA DE SERVICIO por bloqueo de CENTRAL", "", "err"),
    ("Incidencia reportada (Fuga); se mantiene en FUERA DE SERVICIO por alerta climática", "", "err"),
    ("Clima favorable, pero la estación sigue en FUGA hasta que se resuelva la avería", "", "err"),
    ("Imposible conectar con WS-01. Mensajes no comprensibles (error de integridad o descifrado con "
     "clave simétrica). El fallo persiste.", "", "err"),
    ("Imposible acceder al clima. Conexión con OpenWeather no disponible (Madrid: TIMEOUT).", "", "err"),
    ("Imposible acceder al clima de Atlantis: ciudad no encontrada (HTTP 404).", "", "err"),
    ("WM_Registry no accesible para consultar el estado de registro de las WS (URLError).", "", "err"),
    ("WM_Registry no responde: no se pudo verificar la credencial de WS-01 (timeout).", "", "err"),
    ("Autenticación DENEGADA para WS-01: estación no registrada en WM_Registry.", "", "err"),
    ("Conexión rechazada desde 10.0.0.5: TLS no negociado (timed out)", "", "err"),
    ("API_Central CAÍDA de forma inesperada (OSError: x). El núcleo de Central y los riegos continúan; "
     "se intentará relanzar.", "", "err"),
    ("ALERTA METEOROLÓGICA [WS-01 - Madrid]: Temperatura 3.0ºC < 5ºC. Pasando a Fuera de Servicio.", "", "err"),
    ("ALERTA METEOROLÓGICA [WS-05 - Seville]: Temperatura de congelación (-6.0ºC). Riego en curso: terminará "
     "con normalidad y después la estación pasará a Fuera de Servicio.", "", "err"),
    ("Claves REVOCADAS para estación WS-01. Estado: FUERA DE SERVICIO.", "", "err"),
    ("-> Operario FO-01: Fuga detectada: RIEGO INTERRUMPIDO INMEDIATAMENTE", "", "err"),
    ("-> Operario FO-01: DENEGADO: El Engine no confirmó el inicio del riego en 10 segundos", "", "err"),
    ("Orden START NO enviada al Engine: la estación no tiene clave simétrica vigente", "", "err"),
    ("ERROR: no se pudo guardar un evento de auditoría en SQLite (OperationalError)", "", "err"),
    # --- Avisos ---
    ("WM_W no disponible: sin información meteorológica desde las 10:00:00 (más de 15 s). Se conserva "
     "el último clima válido; los riegos continúan y las alertas vigentes no cambian.", "", "warn"),
    ("Puesta en FUERA DE SERVICIO por orden de CENTRAL", "", "warn"),
    ("Estado cambiado: DISPONIBLE -> FUERA DE SERVICIO", "", "warn"),
    ("No se puede bloquear WS-04: está desconectada.", "", "warn"),
    ("Aviso en consumidor Kafka ws_events (KafkaError: broker). Reintentando...", "", "warn"),
    ("API_Central DETENIDA por el administrador (api off). El servicio de riego continúa; ...", "", "warn"),
    ("-> Operario FO-01: Estación bloqueada por CENTRAL: Riego detenido", "", "warn"),
    ("Riego en curso en WS-01 finalizará normalmente antes de pasar a Fuera de Servicio.", "", "warn"),
    # --- Informativos (neutros) ---
    ("Riego iniciado en estación (operario: FO-01)", "", "info"),
    ("-> Operario FO-01: Estación disponible. Enviando orden de apertura de electroválvula...", "", "info"),
    ("-> Operario FO-01: AUTORIZADO: Riego iniciado en WS-01. Confirmación recibida del Engine", "", "info"),
    ("Estado cambiado: DISPONIBLE -> REGANDO", "", "info"),
    ("Estado de registro de las WS obtenido de WM_Registry.", "", "info"),
    ("Nueva estación dada de alta en CENTRAL: WS-07 (Madrid Chamberí)", "", "info"),
    ("Ubicación meteorológica de WS-01 actualizada en WM_W: Valencia (18.0ºC, Clear)", "", "info"),
    ("Evento FINISHED duplicado ignorado (transaction_id=abc)", "", "info"),
    ("Aviso de clima retirado para Bilbao: la ciudad ya no se consulta (configuración de WM_W modificada).",
     "", "info"),
    ("", "", "info"),
]

AUDIT_CASES = [
    ("Conexión con OpenWeather restaurada para Madrid.", "WEATHER_RESTORED", "ok"),
    ("WM_W vuelve a enviar información meteorológica a Central.", "WEATHER_FEED_RESTORED", "ok"),
    ("API_Central restaurada automáticamente tras una caída inesperada.", "API_RESTORED", "ok"),
    ("Comunicación segura con WS-01 RESTAURADA: nueva clave.", "CHANNEL_RESTORED", "ok"),
    ("Engine operativo. Estación DISPONIBLE.", "RESTORED", "ok"),
    ("Avería resuelta comunicada por Monitor.", "FIXED_INCIDENCE", "ok"),
    ("Estación WS-01 AUTENTICADA con éxito en Central.", "AUTH_SUCCESS", "ok"),
    ("Clima favorable", "WEATHER_NORMAL", "ok"),
    ("Cambio de situación de WS-01: FUGA -> DISPONIBLE", "STATUS_CHANGE", "ok"),
    ("Cambio de situación de WS-01: DISPONIBLE -> FUGA", "STATUS_CHANGE", "err"),
    ("Cambio de situación de WS-01: DISPONIBLE -> REGANDO", "STATUS_CHANGE", "info"),
    ("Estación WS-01 activada por orden de CENTRAL (queda DISPONIBLE)", "STATION_ACTIVATED", "ok"),
    ("Estación WS-01 activada por orden de CENTRAL (queda FUGA)", "STATION_ACTIVATED", "err"),
    ("Imposible acceder al clima.", "WEATHER_ERROR", "err"),
    ("Temperatura baja", "WEATHER_ALERT", "err"),
    ("Autenticación DENEGADA", "AUTH_FAILED", "err"),
    ("Imposible conectar con WS-01", "INTEGRITY_FAIL", "err"),
    ("Pase a FUGA: Engine KO", "LEAK_ALERT", "err"),
    ("Avería/fuga reportada", "LEAK_INCIDENCE", "err"),
    ("API_Central caída de forma inesperada", "API_ERROR", "err"),
    ("El Engine no confirmó", "WATERING_TIMEOUT", "err"),
    ("Orden no enviada", "KAFKA_CMD_NOT_SENT", "err"),
    ("Mensaje rechazado", "KAFKA_REJECTED", "err"),
    # Acciones observadas en test_release2 con Kafka real (descripciones reales de Central)
    ("Mensaje de WS-01 rechazado: claves simétricas revocadas por Central.", "REJECTED_REVOKED", "err"),
    ("Autenticación DENEGADA para WS-01: credencial invalidada por la revocación de claves.",
     "REJECTED_REVOKED", "err"),
    ("Conexión rechazada desde 10.0.0.5: no se completó el handshake TLS con Central.", "TLS_FAILED", "err"),
    ("Notificación climática rechazada: token no válido", "WEATHER_AUTH_DENIED", "err"),
    ("Estación WS-01 re-autenticada tras revocación: nueva clave simétrica emitida.", "KEY_RENEWED", "ok"),
    ("WM_W no disponible: sin información meteorológica", "WEATHER_FEED_LOST", "warn"),
    ("Claves revocadas", "KEY_REVOCATION", "warn"),
    ("Estación bloqueada", "STATION_BLOCKED", "warn"),
    ("API_Central detenida", "API_STOPPED", "warn"),
    ("Aviso de clima retirado para Bilbao", "WEATHER_ERROR_CLEARED", "info"),
    ("Nueva estación WS-07 dada de alta", "STATION_REGISTERED", "info"),
]


@unittest.skipUnless(NODE, "Node.js no está instalado")
class FrontEventClassificationTest(unittest.TestCase):

    def _check(self, cases):
        got = classify_all([[t, a] for t, a, _ in cases])
        wrong = [(t, a, exp, g) for (t, a, exp), g in zip(cases, got) if g != exp]
        self.assertEqual(wrong, [], "Clasificación incorrecta (texto, acción, esperada, obtenida):\n"
                         + "\n".join(map(repr, wrong)))

    def test_01_log_messages(self):
        self._check(LOG_CASES)

    def test_02_audit_actions(self):
        self._check(AUDIT_CASES)

    def test_03_accents_and_case_do_not_matter(self):
        self._check([
            ("averia de fuga resuelta. estacion disponible de nuevo.", "", "ok"),
            ("AVERÍA / FUGA DETECTADA", "", "err"),
            ("conexión con openweather RESTAURADA para Sevilla.", "", "ok"),
        ])

    def test_04_recovery_messages_exist_in_central(self):
        """Los textos de recuperación probados son los que Central produce realmente."""
        src = read_text(CENTRAL)
        for fragment in ("Avería de fuga RESUELTA", "Estación disponible de nuevo.",
                         "Engine operativo confirmado. Estación disponible de nuevo.",
                         "Conexión con OpenWeather restaurada para",
                         "WM_W vuelve a enviar información meteorológica a Central.",
                         "WM_Registry accesible de nuevo",
                         "API_Central RESTAURADA tras la caída",
                         "Activada y en servicio (DISPONIBLE)",
                         "RESTAURADA: {how}", "Alerta cancelada.",
                         "Estado cambiado: {old_status} -> {new_status}"):
            self.assertIn(fragment, src)


class FrontEventViewsTest(unittest.TestCase):
    """Todas las vistas de eventos usan el clasificador; no quedan listas de palabras sueltas."""

    @classmethod
    def setUpClass(cls):
        cls.html = read_text(INDEX)

    def test_10_no_isolated_keyword_lists_remain(self):
        self.assertNotIn("errKeywords", self.html)
        self.assertNotIn("isAlert", self.html)
        self.assertNotIn("isCrit", self.html)

    def test_11_views_use_classifier(self):
        # buzón de WM_W, caja de errores, feed del mapa, consola, seguridad y tabla de auditoría
        self.assertGreaterEqual(self.html.count("classifyEvent("), 7)
        for marker in ("weatherMsgBox", "renderErrorsAndLogs", "events-feed", "logBox",
                       "securityIncidentsBox", "renderAuditTable"):
            self.assertIn(marker, self.html)

    def test_12_positive_styles_defined(self):
        self.assertRegex(self.html, r"\.log-ok\s*\{[^}]*#22c55e")
        self.assertRegex(self.html, r"\.act-ok\s*\{")
        self.assertRegex(self.html, r"\.event-text\.ev-ok\s*\{")

    def test_13_badge_counts_only_incidents_and_warnings(self):
        self.assertIn("if (kind !== \"ok\") warningCount++;", self.html)
        self.assertIn("${warningCount} aviso", self.html)


if __name__ == "__main__":
    unittest.main(verbosity=2)
