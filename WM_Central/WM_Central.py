#!/usr/bin/env python3
"""
WM_Central: Módulo central de control y gobierno de la red de riego WaterManagement.
Funcionalidades:
  - Servidor de sockets TCP sobre TLS para autenticación y supervisión de estaciones de riego (WM_WS_M).
  - Integración con Apache Kafka para mensajería con operarios (WM_FO) y motores (WM_WS_E).
  - Base de Datos relacional SQLite para operarios, estaciones e historial de riegos.
  - Cuadro de mandos / panel en tiempo real en consola (códigos de color ANSI requeridos).
  - Interfaz web interactiva en tiempo real (según Figuras 1 y 2 del enunciado), ideal para Railway y navegador.
  - Comandos interactivos de operador central: iniciar riego, bloquear (fuera de servicio), activar.
"""

import argparse
import hmac
import ipaddress
import http.server
import json
import os
import re
import signal
import socket
import sqlite3
import ssl
import sys
import threading
import time
import urllib.parse
import uuid
from datetime import datetime
from typing import Dict, Any, List, Optional

STATION_ID_RE = re.compile(r"^WS-\d{2,}$")

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from common import (
    STATUS_AVAILABLE, STATUS_WATERING, STATUS_LEAK, STATUS_OUT_OF_SERVICE, STATUS_OFFLINE,
    STATUS_STYLES, COLOR_RESET, COLOR_BOLD, COLOR_BLINK, format_status,
    format_station_status, station_incident_text,
    server_handshake, serve_one_socket,
    TOPIC_REQUESTS, TOPIC_REPLIES, TOPIC_COMMANDS, TOPIC_EVENTS, TOPIC_STATUS,
    ensure_topics, make_producer, send_kafka, make_consumer,
    parse_addr, parse_host_port_pair, safe_db_path
)
from wm_crypto import (
    generate_symmetric_key, encrypt_message, decrypt_message, is_encrypted,
    ensure_tls_certificate, require_cryptography, key_fingerprint,
    seal_kafka_message, open_kafka_message, next_kafka_seq, KAFKA_KIND_COMMAND, KAFKA_KIND_EVENT
)

class WMCentral:
    # Nombres/IP que cubre siempre el certificado TLS de Central (canal con WM_WS_M)
    DEFAULT_TLS_SAN = ("localhost", "central", "127.0.0.1")

    def __init__(self, socket_port: int, kafka_bootstrap: str, web_port: int = 0, db_path: str = "central.db",
                 tls_cert: Optional[str] = None, tls_key: Optional[str] = None,
                 tls_san: Optional[List[str]] = None):
        self.socket_port = socket_port
        self.kafka_bootstrap = kafka_bootstrap
        self.web_port = web_port
        self.db_path = safe_db_path(db_path)
        # Auditoría en fichero junto a la base de datos persistente (o en $WM_AUDIT_LOG)
        self.audit_log_path = os.getenv("WM_AUDIT_LOG") or os.path.join(
            os.path.dirname(os.path.abspath(self.db_path)), "audit.log")
        self._audit_failures: Dict[str, float] = {}
        # Última IP conocida del Monitor de cada WS (origen de sus eventos, también los de Kafka)
        self._station_ip: Dict[str, str] = {}
        self.lock = threading.RLock()
        self.running = True

        # Conexiones activas de sockets con monitores {ws_id: socket}
        self.station_sockets: Dict[str, socket.socket] = {}

        # Log en memoria para el panel y web
        self.recent_logs: List[Dict[str, str]] = []

        # Seguridad Release 2: Claves simétricas únicas por estación {ws_id: key}
        self.station_keys: Dict[str, str] = {}

        # Auditoría estructurada (Release 2)
        self.recent_audits: List[Dict[str, Any]] = []

        # Canal Kafka cifrado con los Engine (Release 2): números de secuencia por estación.
        # _cmd_seq: último enviado en ws_commands; _evt_seq: último aceptado en ws_events (clave vigente).
        self.kafka_cmd_lock = threading.Lock()
        self._cmd_seq: Dict[str, int] = {}
        self._evt_seq: Dict[str, int] = {}
        # Limitación de la auditoría de mensajes rechazados {(entidad, motivo): [último_registro, omitidos]}
        self._kafka_reject_audit: Dict[tuple, list] = {}

        # Estado de alta de cada WS en WM_Registry (consultado periódicamente por HTTPS)
        # registry_available: None = aún sin consultar, False = Registry no accesible
        self.registry_registered: Dict[str, bool] = {}
        self.registry_available: Optional[bool] = None
        self.registry_checked_at: Optional[str] = None

        # Revocación: huella de la última credencial aceptada por WS y de la credencial en uso al revocar
        # (tras una revocación solo se acepta una credencial renovada en WM_Registry)
        self._last_cred_fp: Dict[str, str] = {}
        # Transacciones cuyo START se canceló por una alerta antes de confirmarse {transaction_id: hora}
        self._weather_cancelled_tx: Dict[str, float] = {}
        self._revoked_cred_fp: Dict[str, Optional[str]] = {}
        # Recuperación/transferencia de identidad en WM_Registry ('epoch' de cada WS): epoch con que se
        # autenticó la sesión vigente y huella de la credencial de la sesión sustituida por una transferencia
        # (a la que se responde TRANSFERRED para que el Monitor antiguo deje de reintentar).
        self._session_epoch: Dict[str, int] = {}
        self._superseded_fp: Dict[str, str] = {}
        # 'epoch' devuelto por la última verificación de credencial de cada hilo de conexión
        self._auth_epoch = threading.local()

        # Alertas meteorológicas activas (Release 2 - WM_W) {ws_id: alert_info}
        self.weather_alerts: Dict[str, Dict[str, Any]] = {}
        # Estado meteorológico actual de todas las estaciones (con o sin alerta) {ws_id: weather_info}
        self.weather_status: Dict[str, Dict[str, Any]] = {}
        # Errores de acceso a OpenWeather reportados por WM_W {city_key: error_info}
        self.weather_service_errors: Dict[str, Dict[str, Any]] = {}
        # Llegada de información de WM_W (independiente de las alertas y del estado de las WS):
        # instante de la última notificación autenticada recibida y aviso de "sin datos" vigente
        self._weather_feed_last: Optional[float] = None
        self._weather_feed_last_str: Optional[str] = None
        self._weather_feed_stale = False
        # Estado del CANAL CIFRADO (independiente del estado operativo de la WS): estaciones cuyos
        # mensajes por socket no se pueden descifrar con su clave vigente {ws_id: {"since", "count"}}.
        # Mientras una WS figure aquí se deniegan sus riegos; sale al recibir un mensaje correcto,
        # al re-autenticarse (clave nueva) o al revocarse sus claves.
        self._integrity_failed_ws: Dict[str, Dict[str, Any]] = {}
        # API_Central (servidor HTTP) gestionado de forma independiente del núcleo: se puede detener y
        # recuperar sin interrumpir Central ni los riegos. _api_stopped_by_admin distingue una parada
        # voluntaria ('api off', sin reinicio automático) de una caída inesperada (se relanza sola).
        self._web_server = None
        self._web_thread: Optional[threading.Thread] = None
        self._api_lock = threading.RLock()
        self._api_stopped_by_admin = False
        self._api_crashed = False
        self._stopping = False

        # Configuración de WM_Registry
        self.registry_db_path = os.getenv("WM_REGISTRY_DB", "registry.db")
        self.registry_url = os.getenv("WM_REGISTRY_URL", "https://localhost:5500")
        # Certificado del Registry usado como CA de confianza para validar el canal HTTPS
        self.registry_ca = os.getenv(
            "WM_REGISTRY_CA", os.path.join(ROOT_DIR, "WM_Registry", "certs", "registry_cert.pem")
        )

        # Canal TLS con los monitores (Release 2): certificado autofirmado propio de Central.
        # Los SAN deben incluir el nombre/IP con el que los Monitores contactan con Central.
        certs_dir = os.path.join(ROOT_DIR, "WM_Central", "certs")
        self.tls_cert = tls_cert or os.path.join(certs_dir, "central_cert.pem")
        self.tls_key = tls_key or os.path.join(certs_dir, "central_key.pem")
        extra_san = [x.strip() for x in (tls_san or []) if x and x.strip()]
        self.tls_san = list(dict.fromkeys(list(self.DEFAULT_TLS_SAN) + extra_san))
        self._tls_ctx: Optional[ssl.SSLContext] = None

        # Inicialización de la base de datos SQLite
        self._init_db()
        self._load_recent_audits()

        # Carga en memoria del estado de las estaciones desde la base de datos
        # IMPORTANTE (según punto 1 del enunciado): Ante reinicio, todas las estaciones conocidas
        # se inicializan en estado DESCONECTADA hasta que conecten por socket.
        self.stations: Dict[str, Dict[str, Any]] = {}
        self._load_stations_from_db()

        # Inicialización de Kafka
        print(f"[CENTRAL] Configurando tópicos de Kafka en {self.kafka_bootstrap}...")
        ensure_topics(self.kafka_bootstrap, max_retries=2, delay=0.5)
        self.producer = make_producer(self.kafka_bootstrap)

    # --------------------------------------------------------------------------
    # GESTIÓN DE BASE DE DATOS SQLITE
    # --------------------------------------------------------------------------

    #GUARDAR RECUPERAR Y ACTUALIZAR LA INFO DEL SISTEMA

    #establece una conexión con SQLite pata que Central pueda consultar,
    #guardar y modificar información
    def _get_db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn


    #inicializar la BD: se prepara la BD y se asegura de que existen
    #las tablas necesarias
    MAX_LAB_OPERATORS = 20   # operarios FO-01..FO-20 garantizados en la tabla de operarios

    def _init_db(self):
        with self.lock, self._get_db() as db:
            # Tabla de operarios autorizados
            db.execute("""
                CREATE TABLE IF NOT EXISTS operators (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL
                )
            """)
            # Tabla de estaciones de riego
            db.execute("""
                CREATE TABLE IF NOT EXISTS stations (
                    id TEXT PRIMARY KEY,
                    location TEXT NOT NULL,
                    status TEXT NOT NULL
                )
            """)
            # Tabla con el historial de riegos
            db.execute("""
                CREATE TABLE IF NOT EXISTS watering_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ws_id TEXT NOT NULL,
                    operator_id TEXT NOT NULL,
                    start_time TEXT NOT NULL,
                    end_time TEXT NOT NULL,
                    total_vol REAL NOT NULL,
                    duration_sec INTEGER NOT NULL,
                    reason TEXT NOT NULL
                )
            """)
            # Tabla de auditoría estructurada (Release 2)
            db.execute("""
                CREATE TABLE IF NOT EXISTS audit_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    entity TEXT NOT NULL,
                    source_ip TEXT NOT NULL,
                    action TEXT NOT NULL,
                    description TEXT NOT NULL,
                    details TEXT
                )
            """)
            # Revocación de claves (Release 2): sobrevive a reinicios de Central.
            # Se guardan huellas SHA-256 de las credenciales, nunca las credenciales.
            db.execute("""
                CREATE TABLE IF NOT EXISTS station_security (
                    ws_id TEXT PRIMARY KEY,
                    last_cred_fp TEXT,
                    revoked INTEGER NOT NULL DEFAULT 0,
                    revoked_cred_fp TEXT,
                    central_block INTEGER NOT NULL DEFAULT 0,
                    revoked_at TEXT
                )
            """)
            sec_cols = {f[1] for f in db.execute("PRAGMA table_info(station_security)")}
            if "central_block" not in sec_cols:
                db.execute("ALTER TABLE station_security ADD COLUMN central_block INTEGER NOT NULL DEFAULT 0")
            # Transferencia de identidad (migración aditiva)
            if "last_epoch" not in sec_cols:
                db.execute("ALTER TABLE station_security ADD COLUMN last_epoch INTEGER NOT NULL DEFAULT 0")
            if "superseded_fp" not in sec_cols:
                db.execute("ALTER TABLE station_security ADD COLUMN superseded_fp TEXT")
            # Añadir identificador único sin perder el historial anterior
            columnas = {
                fila[1] for fila in db.execute("PRAGMA table_info(watering_history)")
            }

            if "transaction_id" not in columnas:
                db.execute(
                    "ALTER TABLE watering_history ADD COLUMN transaction_id TEXT"
                )

            db.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_watering_transaction
                ON watering_history(transaction_id)
            """)

            # introducimos operarios y estaciones iniciales de ejemplo
            # si las tablas están vacías

            # Operarios iniciales de ejemplo si la tabla está vacía
            cur = db.execute("SELECT COUNT(*) FROM operators")
            if cur.fetchone()[0] == 0:
                initial_ops = [
                    ("FO-01", "Operario 1 - Juan Pérez"),
                    ("FO-02", "Operario 2 - María Gómez"),
                    ("FO-03", "Operario 3 - Carlos Ruiz"),
                    ("FO-04", "Operario 4 - Laura Sanz"),
                    ("FO-05", "Operario 5 - Pedro Marín"),
                ]
                db.executemany("INSERT INTO operators VALUES (?, ?)", initial_ops)

            # Operarios FO-01..FO-20 disponibles para el despliegue automatizado (deploy/lab.sh admite
            # hasta 20). INSERT OR IGNORE: los ya existentes conservan su nombre y sus datos.
            db.executemany("INSERT OR IGNORE INTO operators VALUES (?, ?)",
                           [(f"FO-{n:02d}", f"Operario {n}") for n in range(1, self.MAX_LAB_OPERATORS + 1)])

            # Estaciones iniciales de ejemplo si la tabla está vacía
            cur = db.execute("SELECT COUNT(*) FROM stations")
            if cur.fetchone()[0] == 0:
                initial_stations = [
                    ("WS-01", "River Park Norte", STATUS_OFFLINE),
                    ("WS-02", "River Park Sur", STATUS_OFFLINE),
                    ("WS-03", "Riverside Gardens", STATUS_OFFLINE),
                    ("WS-04", "Central Park Este", STATUS_OFFLINE),
                    ("WS-05", "North Roundabout", STATUS_OFFLINE),
                ]
                db.executemany("INSERT INTO stations VALUES (?, ?, ?)", initial_stations)

            # Marcamos todas las estaciones como DESCONECTADAS al arrancar ya que
            # central todavía no sabe si están funcionando
            db.execute("UPDATE stations SET status = ?", (STATUS_OFFLINE,))
            db.commit()

    #cargamos las estaciones guardadas en SQLite en memoria para que Central pueda gestionarlas
    def _load_stations_from_db(self):
        with self.lock, self._get_db() as db:
            rows = db.execute("SELECT id, location, status FROM stations").fetchall()
            for r in rows:
                self.stations[r["id"]] = {
                    "id": r["id"],
                    "location": r["location"],
                    "status": STATUS_OFFLINE,
                    "flow": 0.0,
                    "vol": 0.0,
                    "operator": None,
                    "start_time": None,
                    "transaction_id": None,
                    "pending_start": False,
                    "pending_since": None,
                    "engine_ok": False,
                    "engine_reason": "Engine no conectado al Monitor",
                    "last_active": time.time(),
                }
            # Revocaciones vigentes: la WS sigue FUERA DE SERVICIO hasta re-autenticarse con una
            # credencial renovada, conservando si ya estaba fuera de servicio por otro motivo
            for r in db.execute("SELECT * FROM station_security").fetchall():
                if r["last_cred_fp"]:
                    self._last_cred_fp[r["ws_id"]] = r["last_cred_fp"]
                self._session_epoch[r["ws_id"]] = int(r["last_epoch"] or 0)
                if r["superseded_fp"]:
                    self._superseded_fp[r["ws_id"]] = r["superseded_fp"]
                st = self.stations.get(r["ws_id"])
                if r["revoked"] and st:
                    st["keys_revoked"] = True
                    st["central_block"] = bool(r["central_block"])
                    st["status"] = STATUS_OUT_OF_SERVICE
                    self._revoked_cred_fp[r["ws_id"]] = r["revoked_cred_fp"]

    def _keep_oos_after_reauth(self, ws_id: str, central_block: bool) -> bool:
        """Tras re-autenticarse una WS revocada sigue FUERA DE SERVICIO si tiene un bloqueo manual
        de CENTRAL (central_block) o una alerta climática vigente."""
        return bool(central_block) or ws_id in self.weather_alerts

    def _resolve_leak_locked(self, ws_id: str, st: dict) -> bool:
        """Avería resuelta en una WS en FUGA (requiere self.lock). Solo vuelve a DISPONIBLE si no queda
        ninguna otra causa: con alerta climática vigente pasa a FUERA DE SERVICIO (y se bloquea el Engine).
        Si la fuga cortó un riego con la alerta climática pendiente, el Engine quedó bloqueado: al quedar
        DISPONIBLE se le envía ACTIVATE. Devuelve True si la WS queda FUERA DE SERVICIO."""
        if ws_id in self.weather_alerts:
            st.pop("engine_weather_blocked", None)  # el BLOCK deja el Engine en el estado que corresponde
            self.set_station_status(ws_id, STATUS_OUT_OF_SERVICE)
            self.send_ws_command(ws_id, "BLOCK")
            return True
        self.set_station_status(ws_id, STATUS_AVAILABLE)
        if st.pop("engine_weather_blocked", False) and not st.get("keys_revoked") and not st.get("central_block"):
            self.send_ws_command(ws_id, "ACTIVATE")
        return False

    def _mark_leak_cut_weather_block(self, ws_id: str, st: dict):
        """Una fuga cortó un riego con la alerta climática pendiente: el Engine queda bloqueado (BLOCKED)
        aunque Central muestre FUGA. Se anota para levantar ese bloqueo cuando ya no haya alerta."""
        if st.get("pending_weather_stop") or ws_id in self.weather_alerts:
            st["engine_weather_blocked"] = True

    def _save_security_state(self, ws_id: str):
        """Persiste el estado de revocación y la huella de la última credencial de una WS."""
        st = self.stations.get(ws_id) or {}
        revoked = bool(st.get("keys_revoked"))
        with self.lock, self._get_db() as db:
            db.execute(
                """INSERT INTO station_security (ws_id, last_cred_fp, revoked, revoked_cred_fp,
                                                 central_block, revoked_at, last_epoch, superseded_fp)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(ws_id) DO UPDATE SET
                       last_cred_fp = excluded.last_cred_fp,
                       last_epoch = excluded.last_epoch,
                       superseded_fp = excluded.superseded_fp,
                       revoked = excluded.revoked,
                       revoked_cred_fp = excluded.revoked_cred_fp,
                       central_block = excluded.central_block,
                       revoked_at = CASE WHEN excluded.revoked = 1
                                         THEN COALESCE(station_security.revoked_at, excluded.revoked_at)
                                         ELSE NULL END""",
                (ws_id, self._last_cred_fp.get(ws_id), int(revoked),
                 self._revoked_cred_fp.get(ws_id) if revoked else None,
                 int(bool(st.get("central_block"))) if revoked else 0,
                 datetime.now().isoformat() if revoked else None,
                 int(self._session_epoch.get(ws_id, 0)), self._superseded_fp.get(ws_id))
            )
            db.commit()

    # convierte los códigos de error que recibe Central en
    # mensajes comprensibles para el operario
    @staticmethod
    def _format_leak_reason(reason_code: str) -> str:
        code = (reason_code or "").strip().upper()
        if code == "NO_ENGINE":
            return "Engine no conectado al Monitor"
        if code == "SENSOR_KO":
            return "Avería / fuga detectada en Engine"
        return "Avería / fuga detectada o Engine no operativo"

    # guardar o modificar la información de una estación en la base de datos SQLite
    def _update_station_db(self, ws_id: str, location: Optional[str] = None, status: Optional[str] = None):
        with self.lock, self._get_db() as db:
            if location and status:
                db.execute(
                    "INSERT INTO stations (id, location, status) VALUES (?, ?, ?) "
                    "ON CONFLICT(id) DO UPDATE SET location=excluded.location, status=excluded.status",
                    (ws_id, location, status)
                )
            elif status:
                db.execute("UPDATE stations SET status = ? WHERE id = ?", (status, ws_id))
            elif location:
                db.execute("UPDATE stations SET location = ? WHERE id = ?", (location, ws_id))
            db.commit()

    # permite guardar los datos de cada riego realizado:
    # estación, operario, volumen, duración, motivo
    def _record_watering_history(self, ws_id: str, op_id: str, start_time: str, end_time: str,
                                 total_vol: float, duration_sec: int, reason: str,
                                 transaction_id: Optional[str] = None) -> bool:
        """Registra una transacción de riego de forma idempotente en SQLite.
        Devuelve True si se insertó un nuevo registro o False si la transacción ya existía."""
        clean_op = op_id or "MANUAL"
        clean_start = start_time or ""
        clean_end = end_time or datetime.now().isoformat()
        tx_id = (str(transaction_id).strip() if transaction_id else "") or (
            f"{ws_id}:{clean_op}:{clean_start}:{reason}:{total_vol:.2f}:{duration_sec}"
        )

        with self.lock, self._get_db() as db:
            existing = db.execute(
                "SELECT id, total_vol, duration_sec, reason FROM watering_history WHERE transaction_id = ?",
                (tx_id,)
            ).fetchone()
            if existing is not None:
                if total_vol > float(existing["total_vol"]) or duration_sec > int(existing["duration_sec"]):
                    db.execute(
                        """
                        UPDATE watering_history
                        SET total_vol = MAX(total_vol, ?),
                            duration_sec = MAX(duration_sec, ?),
                            end_time = ?
                        WHERE transaction_id = ?
                        """,
                        (total_vol, duration_sec, clean_end, tx_id),
                    )
                    db.commit()
                return False

            try:
                db.execute("""
                    INSERT INTO watering_history (
                        ws_id, operator_id, start_time, end_time,
                        total_vol, duration_sec, reason, transaction_id
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, (ws_id, clean_op, clean_start, clean_end, total_vol, duration_sec, reason, tx_id))
                db.commit()
                return True
            except sqlite3.IntegrityError:
                return False

    # --------------------------------------------------------------------------
    # AUDITORÍA ESTRUCTURADA Y SEGURIDAD (RELEASE 2)
    # --------------------------------------------------------------------------
    def audit_event(self, entity: str, source_ip: str, action: str, description: str, details: str = ""):
        """Registra un evento estructurado de auditoría en memoria, base de datos y fichero.
        Fecha y hora ISO 8601 con zona horaria. Cada campo se guarda en una sola línea para que
        ningún texto recibido pueda simular entradas adicionales en el fichero."""
        timestamp = datetime.now().astimezone().isoformat(timespec="seconds")
        one_line = lambda v: " ".join(str(v if v is not None else "").split())
        entry = {
            "timestamp": timestamp,
            "entity": one_line(entity) or "DESCONOCIDA",
            "source_ip": one_line(source_ip) or "LOCAL",
            "action": one_line(action),
            "description": one_line(description),
            "details": one_line(details),
        }
        with self.lock:
            self.recent_audits.append(entry)
            if len(self.recent_audits) > 100:
                self.recent_audits.pop(0)

        try:
            with self.lock, self._get_db() as db:
                db.execute("""
                    INSERT INTO audit_log (timestamp, entity, source_ip, action, description, details)
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (entry["timestamp"], entry["entity"], entry["source_ip"], entry["action"],
                      entry["description"], entry["details"]))
                db.commit()
        except Exception as exc:
            self._report_audit_failure("SQLite", exc)

        try:
            with open(self.audit_log_path, "a", encoding="utf-8") as f:
                f.write(f"[{entry['timestamp']}] [{entry['entity']}@{entry['source_ip']}] "
                        f"[{entry['action']}] {entry['description']} | {entry['details']}\n")
        except Exception as exc:
            self._report_audit_failure("fichero", exc)

    def _report_audit_failure(self, sink: str, exc: Exception):
        """Un fallo al guardar la auditoría nunca se oculta: se avisa por consola y en el log de
        Central (visible en API_Central y el Front), como máximo una vez cada 30 s por destino.
        Solo se indica el tipo de error, sin contenido del evento."""
        now = time.time()
        with self.lock:
            if now - self._audit_failures.get(sink, 0.0) < 30.0:
                return
            self._audit_failures[sink] = now
        msg = f"ERROR: no se pudo guardar un evento de auditoría en {sink} ({exc.__class__.__name__})"
        print(f"[CENTRAL] {msg}", file=sys.stderr, flush=True)
        self.log(msg)

    def _load_recent_audits(self):
        """Recupera de SQLite los últimos 100 eventos para API_Central y el Front tras reiniciar."""
        try:
            with self.lock, self._get_db() as db:
                rows = db.execute("""
                    SELECT timestamp, entity, source_ip, action, description, details
                    FROM audit_log ORDER BY id DESC LIMIT 100
                """).fetchall()
            self.recent_audits = [dict(r) for r in reversed(rows)]
        except Exception as exc:
            self._report_audit_failure("SQLite (lectura)", exc)

    def _ws_origin(self, ws_id: str) -> str:
        """IP conocida del Monitor de una WS; 'DESCONOCIDO' si no se conoce (nunca se inventa)."""
        return self._station_ip.get(ws_id) or "DESCONOCIDO"

    def refresh_registry_status(self) -> bool:
        """Consulta a WM_Registry (API HTTPS, certificado validado) qué WS están dadas de alta.
        Una sola petición para todas las estaciones; solo se guarda si cada WS está registrada."""
        try:
            import urllib.request
            if not os.path.isfile(self.registry_ca):
                raise FileNotFoundError(f"certificado del Registry no encontrado en {self.registry_ca}")
            ctx = ssl.create_default_context(cafile=self.registry_ca)
            with urllib.request.urlopen(f"{self.registry_url}/api/stations", context=ctx, timeout=3.0) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            registered = {
                str(item.get("id", "")).strip().upper(): str(item.get("status", "ACTIVE")).upper() == "ACTIVE"
                for item in data.get("stations", []) if isinstance(item, dict)
            }
            epochs = {}
            for item in data.get("stations", []):
                if isinstance(item, dict) and isinstance(item.get("epoch"), int) and not isinstance(item.get("epoch"), bool):
                    epochs[str(item.get("id", "")).strip().upper()] = item["epoch"]
            ok = True
        except Exception as exc:
            registered, ok, epochs = None, False, {}
            reason = exc.__class__.__name__
        with self.lock:
            was_available = self.registry_available
            self.registry_available = ok
            self.registry_checked_at = datetime.now().strftime("%H:%M:%S")
            if ok:
                self.registry_registered = registered
        if epochs:
            self.handle_registry_epochs(epochs)
        if ok and was_available is False:
            self.log("WM_Registry accesible de nuevo: estado de registro de las WS actualizado.")
        elif ok and was_available is None:
            self.log("Estado de registro de las WS obtenido de WM_Registry.")
        elif not ok and was_available is not False:
            self.log(f"WM_Registry no accesible para consultar el estado de registro de las WS ({reason}).")
        return ok

    def run_registry_status_poller(self, interval: float = 10.0):
        """Mantiene actualizado el estado de registro (cada 'interval' segundos)."""
        while self.running:
            self.refresh_registry_status()
            time.sleep(interval)

    def _registry_fields(self, ws_id: str) -> Dict[str, Any]:
        """Estado de registro de una WS para la API: True/False, o None si el Registry no está accesible."""
        known = self.registry_available is True
        return {
            "registry_registered": self.registry_registered.get(ws_id, False) if known else None,
            "registry_available": bool(known),
            "registry_checked_at": self.registry_checked_at,
        }

    # Motivos de check_registry_credential(): VALID, EXPIRED (token caducado, renovable por la WS con su
    # credencial actual), INVALID / NOT_REGISTERED / INACTIVE (credencial no válida) y UNAVAILABLE
    # (WM_Registry no responde: no se puede verificar y se deniega).
    def check_registry_credential(self, ws_id: str, credential: str) -> str:
        """Clasifica la credencial de una estación consultando WM_Registry (BD local o API HTTPS).
        El 'epoch' de la identidad queda en self._auth_epoch.value (por hilo) para la autenticación."""
        reason, epoch = self.check_registry_credential_ex(ws_id, credential)
        self._auth_epoch.value = epoch
        return reason

    def check_registry_credential_ex(self, ws_id: str, credential: str) -> tuple:
        """Como check_registry_credential, y además el 'epoch' de la identidad en WM_Registry
        (número de recuperaciones/transferencias; 0 si el Registry no lo indica)."""
        clean_id = ws_id.strip().upper()
        clean_cred = credential.strip()
        if not clean_cred:
            return "INVALID", 0

        # 1. Consulta directa a la BD de Registry si existe localmente (concluyente si la WS figura en ella)
        if os.path.isfile(self.registry_db_path):
            try:
                with sqlite3.connect(self.registry_db_path, check_same_thread=False) as reg_db:
                    reg_db.row_factory = sqlite3.Row
                    cols = {r[1] for r in reg_db.execute("PRAGMA table_info(registry_stations)")}
                    exp_col = "expires_at" if "expires_at" in cols else "NULL AS expires_at"
                    epoch_col = "epoch" if "epoch" in cols else "0 AS epoch"
                    row = reg_db.execute(
                        f"SELECT credential, {exp_col}, status, {epoch_col} FROM registry_stations WHERE id = ?",
                        (clean_id,)
                    ).fetchone()
                    if row and row["status"] == "ACTIVE":
                        epoch = int(row["epoch"] or 0)
                        # Igual que WM_Registry: EXPIRED solo si la credencial coincide con la vigente
                        if not hmac.compare_digest(row["credential"].encode("utf-8"), clean_cred.encode("utf-8")):
                            return "INVALID", epoch
                        exp = row["expires_at"]
                        if exp:
                            try:
                                if datetime.now() > datetime.fromisoformat(exp):
                                    return "EXPIRED", epoch
                            except ValueError:
                                pass
                        return "VALID", epoch
            except Exception:
                pass

        # 2. Consulta vía API REST HTTPS a WM_Registry
        try:
            import urllib.request
            if not os.path.isfile(self.registry_ca):
                raise FileNotFoundError(f"certificado del Registry no encontrado en {self.registry_ca}")
            # Validación completa del certificado (cadena y nombre de host)
            ctx = ssl.create_default_context(cafile=self.registry_ca)
            url = f"{self.registry_url}/api/verify"
            req_data = json.dumps({"id": clean_id, "credential": clean_cred}).encode("utf-8")
            req = urllib.request.Request(url, data=req_data, headers={"Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(req, context=ctx, timeout=2.5) as resp:
                res = json.loads(resp.read().decode("utf-8"))
                try:
                    epoch = int(res.get("epoch") or 0)
                except (TypeError, ValueError):
                    epoch = 0
                if res.get("valid", False):
                    return "VALID", epoch
                reason = str(res.get("reason") or "INVALID").upper()
                return (reason if reason in ("EXPIRED", "INVALID", "NOT_REGISTERED", "INACTIVE") else "INVALID"), epoch
        except Exception as exc:
            # Sin respuesta verificable del Registry se deniega (no hay aceptación por defecto)
            self.log(f"WM_Registry no responde: no se pudo verificar la credencial de {clean_id} ({exc}). "
                     f"Acceso denegado.", ws_id=clean_id)
        return "UNAVAILABLE", 0

    def verify_registry_credential(self, ws_id: str, credential: str) -> bool:
        """Verifica si la credencial de una estación es válida (vigente) en WM_Registry."""
        return self.check_registry_credential(ws_id, credential) == "VALID"

    def _reject_if_revoked_credential(self, st_id: str, cred_fp: str, client_ip: str) -> Optional[str]:
        """Devuelve la respuesta STATUS#REVOKED si la credencial presentada es la invalidada por una
        revocación de claves de la estación (regla de recuperación exclusiva con la opción 'k')."""
        with self.lock:
            st_prev = self.stations.get(st_id)
            revoked_fp = self._revoked_cred_fp.get(st_id)
            if not (st_prev and st_prev.get("keys_revoked") and revoked_fp is not None
                    and hmac.compare_digest(cred_fp, revoked_fp)):
                return None
        self.audit_event(
            st_id, client_ip, "REJECTED_REVOKED",
            f"Autenticación DENEGADA para {st_id}: credencial invalidada por la revocación de claves.",
            "Se requiere renovar la credencial en WM_Registry (opción 'k' del Monitor)"
        )
        self.log(f"Autenticación DENEGADA para {st_id}: claves revocadas, se requiere "
                 f"credencial renovada", ws_id=st_id)
        return ("STATUS#REVOKED#Claves revocadas por Central: renueve la credencial en "
                "WM_Registry y re-autentiquese (opcion k del Monitor)")

    def _reject_if_transferred_credential(self, st_id: str, cred_fp: str, client_ip: str) -> Optional[str]:
        """STATUS#KO#TRANSFERRED si la credencial presentada es la de una sesión sustituida porque la
        identidad de la WS se recuperó/transfirió en WM_Registry desde otro equipo."""
        with self.lock:
            old_fp = self._superseded_fp.get(st_id)
            if not (old_fp and hmac.compare_digest(cred_fp, old_fp)):
                return None
        if self._audit_throttled(st_id, client_ip, "AUTH_FAILED", "TRANSFERRED",
                                 f"Autenticación DENEGADA para {st_id}: la identidad se transfirió a otro equipo "
                                 f"y esta credencial ya no es válida.", interval=60.0):
            self.log(f"Autenticación DENEGADA para {st_id} desde {client_ip}: identidad transferida a otro equipo.",
                     ws_id=st_id)
        return ("STATUS#KO#TRANSFERRED#La identidad de esta estacion se ha transferido a otro equipo: "
                "este Monitor deja de prestar servicio")

    def handle_registry_epochs(self, epochs: Dict[str, int]):
        """Llamado con el 'epoch' de cada WS que publica WM_Registry. Si una identidad se ha recuperado o
        transferido (epoch mayor que el de su sesión), se invalida la sesión anterior aunque el Monitor
        nuevo aún no se haya autenticado: se cierra su socket y se borra su clave simétrica (el Engine
        antiguo deja de poder enviar mensajes válidos) y su credencial queda marcada como sustituida."""
        for ws_id, epoch in epochs.items():
            with self.lock:
                if epoch <= self._session_epoch.get(ws_id, 0):
                    continue
                prev_fp = self._last_cred_fp.get(ws_id)
                self._session_epoch[ws_id] = epoch
                if prev_fp:
                    self._superseded_fp[ws_id] = prev_fp
                had_key = self.station_keys.pop(ws_id, None) is not None
                self._evt_seq.pop(ws_id, None)
                sock = self.station_sockets.get(ws_id)
                known = ws_id in self.stations
            if sock is not None:
                try:
                    sock.shutdown(socket.SHUT_RDWR)  # su hilo lo cierra y aplica la desconexión habitual
                except (OSError, ValueError):
                    pass
            if known:
                self._save_security_state(ws_id)
                self.audit_event(
                    ws_id, self._ws_origin(ws_id), "SESSION_TRANSFERRED",
                    f"Identidad de {ws_id} recuperada/transferida en WM_Registry (epoch {epoch}): "
                    + ("sesión del Monitor anterior cerrada y clave simétrica anulada." if (sock or had_key)
                       else "la credencial anterior queda invalidada."),
                    "El Monitor anterior recibirá TRANSFERRED si intenta autenticarse de nuevo"
                )
                self.log(f"Identidad de {ws_id} transferida en WM_Registry (epoch {epoch}): sesión anterior invalidada.",
                         ws_id=ws_id)

    def _reject_plaintext_message(self, ws_id: str, client_ip: str, cmd: str) -> str:
        """Rechaza un mensaje operativo recibido sin cifrar de una WS ya autenticada. Se audita con
        frecuencia limitada (no inunda la auditoría) y se responde en claro con un código de control:
        el emisor no ha usado la clave, así que no hay garantía de que pueda descifrar la respuesta."""
        cmd = (cmd or "")[:20]  # texto recibido sin validar: solo se registra un prefijo corto
        if self._audit_throttled(ws_id, client_ip, "REJECTED_PLAINTEXT", "NO_CIFRADO",
                                 f"Mensaje {cmd or '?'} de {ws_id} rechazado: los mensajes operativos "
                                 f"deben llegar cifrados con la clave simétrica de la estación."):
            self.log(f"Mensaje {cmd or '?'} sin cifrar rechazado: se exige cifrado simétrico tras la autenticación.",
                     ws_id=ws_id)
        return "STATUS#KO#NOT_ENCRYPTED#Mensaje rechazado: debe ir cifrado con la clave simetrica de la estacion"

    def _deny_registry_auth(self, st_id: str, client_ip: str, reason: str) -> str:
        """Audita y responde una autenticación denegada por WM_Registry según el motivo."""
        if reason == "EXPIRED":
            code = "TOKEN_EXPIRED"
            desc = f"Autenticación DENEGADA para {st_id}: token caducado en WM_Registry."
            resp = "Token caducado en WM_Registry: renueve la credencial"
        elif reason == "UNAVAILABLE":
            code = "REGISTRY_UNAVAILABLE"
            desc = f"Autenticación DENEGADA para {st_id}: WM_Registry no responde, credencial no verificable."
            resp = "WM_Registry no responde: no se puede verificar la credencial"
        else:
            code = "INVALID_CREDENTIAL"
            detail = {"NOT_REGISTERED": "estación no registrada", "INACTIVE": "estación dada de baja"}.get(
                reason, "credencial inválida")
            desc = f"Autenticación DENEGADA para {st_id}: {detail} en WM_Registry."
            resp = "Autenticacion denegada: credencial invalida o no registrada en Registry"
        self.audit_event(st_id, client_ip, "AUTH_FAILED", desc, f"Motivo: {code}")
        self.log(desc, ws_id=st_id)
        return f"STATUS#KO#{code}#{resp}"

    # --------------------------------------------------------------------------
    # ESTADO DEL CANAL CIFRADO (fallos de integridad por socket)
    # --------------------------------------------------------------------------
    INTEGRITY_AUDIT_INTERVAL = 30.0

    def _channel_integrity_failed(self, ws_id: str, client_ip: str):
        """Registra una trama no descifrable de la WS. El primer fallo de cada episodio se audita y se
        muestra siempre; los siguientes como máximo uno cada 30 s, indicando cuántos se omitieron."""
        now = time.time()
        throttle_key = (ws_id, "INTEGRITY_FAIL", "CLAVE_O_INTEGRIDAD")
        with self.lock:
            entry = self._integrity_failed_ws.get(ws_id)
            first = entry is None
            if first:
                self._integrity_failed_ws[ws_id] = {"since": datetime.now().strftime("%H:%M:%S"), "count": 1}
                # El primer aviso cuenta como el último registrado para la limitación posterior
                self._kafka_reject_audit[throttle_key] = [now, 0]
            else:
                entry["count"] += 1
        err_msg = (f"Imposible conectar con {ws_id}. Mensajes no comprensibles "
                   f"(error de integridad o descifrado con clave simétrica).")
        if first:
            self.audit_event(ws_id, client_ip, "INTEGRITY_FAIL", err_msg,
                             "Motivo: CLAVE_O_INTEGRIDAD | inicio del fallo del canal cifrado")
            self.log(f"{err_msg} Se deniegan sus riegos hasta que se restablezca la comunicación.", ws_id=ws_id)
        elif self._audit_throttled(ws_id, client_ip, "INTEGRITY_FAIL", "CLAVE_O_INTEGRIDAD",
                                   f"{err_msg} El fallo persiste.", self.INTEGRITY_AUDIT_INTERVAL):
            self.log(f"{err_msg} El fallo persiste.", ws_id=ws_id)

    def _channel_integrity_restored(self, ws_id: str, client_ip: str, how: str):
        """Cierra el episodio de fallo de integridad (si lo hay) y audita siempre la recuperación,
        con el número de tramas rechazadas durante el episodio."""
        with self.lock:
            entry = self._integrity_failed_ws.pop(ws_id, None)
            if entry is None:
                return
            self._kafka_reject_audit.pop((ws_id, "INTEGRITY_FAIL", "CLAVE_O_INTEGRIDAD"), None)
        rest_msg = f"Comunicación segura con {ws_id} RESTAURADA: {how}."
        self.log(rest_msg, ws_id=ws_id)
        self.audit_event(ws_id, client_ip, "CHANNEL_RESTORED", rest_msg,
                         f"{entry['count']} tramas rechazadas desde las {entry['since']}")

    def _channel_integrity_closed(self, ws_id: str):
        """Cierra el episodio sin recuperación del canal (p. ej. revocación: ya no hay clave)."""
        with self.lock:
            self._integrity_failed_ws.pop(ws_id, None)
            self._kafka_reject_audit.pop((ws_id, "INTEGRITY_FAIL", "CLAVE_O_INTEGRIDAD"), None)

    def channel_error(self, ws_id: str) -> Optional[Dict[str, Any]]:
        """Fallo vigente del canal cifrado de la WS ({"since", "count"}) o None."""
        with self.lock:
            entry = self._integrity_failed_ws.get(ws_id)
            return dict(entry) if entry else None

    def accepts_new_waterings(self, st: Dict[str, Any]) -> bool:
        """Disponibilidad EFECTIVA para nuevos riegos, separada del estado operativo ("status"): una WS
        DISPONIBLE con el canal cifrado en fallo conserva su estado (la máquina de estados del enunciado
        no cambia), pero no admite riegos porque no entendería la orden (misma regla que request_watering)."""
        with self.lock:
            return st.get("status") == STATUS_AVAILABLE and st.get("id") not in self._integrity_failed_ws

    def revoke_station_keys(self, ws_id: str, source_ip: str = "CENTRAL", origin_note: str = "") -> bool:
        """Revoca las claves simétricas de una estación ante supuesta vulnerabilidad.
        La estación queda FUERA DE SERVICIO y obligada a re-autenticarse."""
        clean_id = ws_id.strip().upper()
        with self.lock:
            if clean_id in self.stations:
                # Última orden con la clave aún vigente: BLOCK por Kafka. Llega al Engine aunque su
                # Monitor no pueda recibir REVOKED (p. ej. corte de red con Central). Tras borrar la
                # clave no se envía ni se acepta nada cifrado con ella.
                if self.station_keys.get(clean_id):
                    self.send_ws_command(clean_id, "BLOCK", reason="KEYS_REVOKED")
                self.station_keys.pop(clean_id, None)
                # Sin clave no hay canal cifrado que vigilar: el fallo de integridad (si lo había) se
                # cierra; la estación queda FUERA DE SERVICIO por la revocación
                self._channel_integrity_closed(clean_id)
                st = self.stations[clean_id]
                old_status = st["status"]
                # La WS sigue FUERA DE SERVICIO (aunque su Monitor se desconecte) hasta que se
                # re-autentique; entonces recupera el servicio salvo que tenga un bloqueo manual de
                # CENTRAL (central_block) o una alerta climática vigente (WM_W las renueva).
                if not st.get("keys_revoked"):
                    # La credencial en uso queda invalidada: solo se aceptará una renovada en WM_Registry
                    self._revoked_cred_fp[clean_id] = self._last_cred_fp.get(clean_id)
                st["keys_revoked"] = True
                self._evt_seq.pop(clean_id, None)
                self._interrupt_watering_for_revocation(clean_id, st)
                self.set_station_status(clean_id, STATUS_OUT_OF_SERVICE)
                self._update_station_db(clean_id, status=STATUS_OUT_OF_SERVICE)
                self._save_security_state(clean_id)

                self.audit_event(
                    entity=clean_id,
                    source_ip=source_ip,
                    action="KEY_REVOCATION",
                    description=f"Claves simétricas revocadas para {clean_id}. Estación pasa de {old_status} a FUERA DE SERVICIO.",
                    details="Vulnerabilidad supuesta. Obliga a nueva autenticación."
                            + (f" | {origin_note}" if origin_note else "")
                )
                self.log(f"Claves REVOCADAS para estación {clean_id}. Estado: FUERA DE SERVICIO.", ws_id=clean_id)
                # No se escribe en el socket desde este hilo (lo atiende el hilo de la conexión):
                # el Monitor recibe STATUS#REVOKED como respuesta a su siguiente mensaje (PING cada 3 s).
                return True
        return False

    def _interrupt_watering_for_revocation(self, ws_id: str, st: Dict[str, Any]):
        """Cierra en Central el riego en curso (o pendiente de confirmar) de una WS revocada.
        Físicamente lo detiene el Monitor (BLOCKED + CLEAR_KEY al Engine). Aquí se consolida el
        historial con el volumen conocido (motivo KEYS_REVOKED) y se avisa al operario; el FINISHED
        tardío del Engine solo actualizará el volumen de esa misma transacción, sin duplicados."""
        op = st.get("operator")
        tx_id = st.get("transaction_id")
        if st["status"] == STATUS_WATERING:
            vol = float(st.get("vol") or 0.0)
            start_iso = st.get("start_time") or datetime.now().isoformat()
            try:
                dur = max(0, int((datetime.now() - datetime.fromisoformat(start_iso)).total_seconds()))
            except ValueError:
                dur = 0
            tx_id = tx_id or f"{ws_id}-{op or 'MANUAL'}-{uuid.uuid4().hex[:12]}"
            inserted = self._record_watering_history(
                ws_id=ws_id, op_id=op or "MANUAL", start_time=start_iso,
                end_time=datetime.now().isoformat(), total_vol=vol, duration_sec=dur,
                reason="KEYS_REVOKED", transaction_id=tx_id,
            )
            if inserted:
                self.notify_operator(
                    op, "SUMMARY", ws_id,
                    f"Riego INTERRUMPIDO: claves de la estación revocadas por CENTRAL ({vol:.2f} L consumidos en {dur} s)",
                    total_vol=vol, duration=dur, reason="KEYS_REVOKED", transaction_id=tx_id
                )
            self.log(f"Riego interrumpido por revocación de claves ({vol:.2f} L, transaction_id={tx_id})", ws_id=ws_id)
        elif st.get("pending_start"):
            self.notify_operator(op, "DENY", ws_id,
                                 "DENEGADO: claves de la estación revocadas por CENTRAL antes de iniciar el riego")
        else:
            return
        st["pending_start"] = False
        st["pending_since"] = None
        st["operator"] = None
        st["transaction_id"] = None
        st["start_time"] = None
        st["flow"] = 0.0
        st["vol"] = 0.0
        st.pop("interrupted_watering", None)
        st.pop("pending_weather_stop", None)

    # Motivo con el que WM_W retira el aviso de una ciudad que deja de consultar (campo 'detail')
    WEATHER_CITY_REMOVED_DETAIL = "ciudad retirada de la configuración de WM_W"

    @staticmethod
    def weather_error_text(city: str, error_code: str, detail: str) -> str:
        """Texto de la guía de corrección para fallos de conexión con OpenWeather; para errores
        identificables (ciudad inexistente, clave, límite de consultas...) se muestra el detalle."""
        connectivity = error_code in ("SIN_RED", "TIMEOUT") or error_code.startswith("HTTP 5")
        if connectivity or not detail:
            return (f"Imposible acceder al clima. Conexión con OpenWeather no disponible "
                    f"({city}: {detail or error_code}).")
        return f"Imposible acceder al clima de {city}: {detail} ({error_code})."

    def handle_weather_error(self, city: str, error_code: str, detail: str = "", source_ip: str = ""):
        """Registra o limpia un aviso de inaccesibilidad a OpenWeather enviado por WM_W
        sin alterar ni cancelar las alertas climáticas ni el último clima real conocido."""
        city_clean = (city or "").strip() or "general"
        key = city_clean.lower()
        with self.lock:
            if error_code:
                prev = self.weather_service_errors.get(key)
                same = bool(prev) and prev.get("error") == error_code
                self.weather_service_errors[key] = {
                    "city": city_clean,
                    "error": error_code,
                    "detail": detail or "Conexión con OpenWeather no disponible",
                    "message": self.weather_error_text(city_clean, error_code, detail),
                    # WM_W repite el aviso en cada ciclo mientras dura: se conserva la hora de inicio
                    "timestamp": prev["timestamp"] if same else datetime.now().strftime("%H:%M:%S"),
                }
                if not same:
                    msg = self.weather_error_text(city_clean, error_code, detail)
                    self.log(msg)
                    self.audit_event("WM_W", source_ip or "WM_W", "WEATHER_ERROR", msg)
            else:
                if key in self.weather_service_errors:
                    self.weather_service_errors.pop(key, None)
                    if detail == self.WEATHER_CITY_REMOVED_DETAIL:
                        msg = (f"Aviso de clima retirado para {city_clean}: la ciudad ya no se consulta "
                               f"(configuración de WM_W modificada).")
                        action = "WEATHER_ERROR_CLEARED"
                    else:
                        msg = f"Conexión con OpenWeather restaurada para {city_clean}."
                        action = "WEATHER_RESTORED"
                    self.log(msg)
                    self.audit_event("WM_W", source_ip or "WM_W", action, msg)

    # --------------------------------------------------------------------------
    # LLEGADA DE INFORMACIÓN DE WM_W (detección de caída de WM_W)
    # --------------------------------------------------------------------------
    # Sin notificaciones de WM_W durante este tiempo (envía cada 4 s) se avisa de que no hay datos
    WEATHER_FEED_STALE_SECONDS = float(os.getenv("WM_W_STALE_SECONDS", "15") or "15")

    def weather_feed_seen(self, source_ip: str = ""):
        """Notificación autenticada de WM_W recibida: si había aviso de "sin datos" se retira."""
        now = time.time()
        with self.lock:
            self._weather_feed_last = now
            self._weather_feed_last_str = datetime.now().strftime("%H:%M:%S")
            was_stale, self._weather_feed_stale = self._weather_feed_stale, False
        if was_stale:
            msg = "WM_W vuelve a enviar información meteorológica a Central."
            self.log(msg)
            self.audit_event("WM_W", source_ip or "WM_W", "WEATHER_FEED_RESTORED", msg)

    def check_weather_feed(self):
        """Avisa UNA vez por episodio si WM_W ha dejado de enviar datos. No cambia el estado de las
        WS, no bloquea riegos, no toca las alertas vigentes y conserva el último clima válido."""
        with self.lock:
            last = self._weather_feed_last
            if last is None or self._weather_feed_stale:
                return
            if time.time() - last < self.WEATHER_FEED_STALE_SECONDS:
                return
            self._weather_feed_stale = True
            last_str = self._weather_feed_last_str
        msg = (f"WM_W no disponible: sin información meteorológica desde las {last_str} "
               f"(más de {self.WEATHER_FEED_STALE_SECONDS:g} s). Se conserva el último clima válido; "
               f"los riegos continúan y las alertas vigentes no cambian.")
        self.log(msg)
        self.audit_event("WM_W", "CENTRAL", "WEATHER_FEED_LOST", msg)

    def weather_feed_view(self) -> Dict[str, Any]:
        """Estado de la llegada de datos de WM_W para API_Central y el Front."""
        with self.lock:
            last = self._weather_feed_last
            if last is None:
                status = "SIN_CONTACTO"
            else:
                status = "SIN_DATOS" if self._weather_feed_stale else "OK"
            return {"status": status, "last_update": self._weather_feed_last_str,
                    "seconds_since_update": None if last is None else int(time.time() - last),
                    "stale_after_seconds": self.WEATHER_FEED_STALE_SECONDS}

    def run_weather_feed_watchdog(self, interval: float = 5.0):
        while self.running:
            time.sleep(interval)
            try:
                self.check_weather_feed()
            except Exception:
                pass

    def handle_weather_alert(self, ws_id: str, city: str, temp: float, cond: str,
                             alert_active: bool, reason: str, source_ip: str = ""):
        """Procesa una notificación meteorológica de WM_W recibida a través de API_Central."""
        clean_id = ws_id.strip().upper()
        now_str = datetime.now().strftime("%H:%M:%S")
        with self.lock:
            if city and city.strip().lower() in self.weather_service_errors:
                # El clima válido puede llegar antes que la retirada explícita del aviso (WM_W envía
                # ambas en paralelo): la recuperación se audita aquí para no perderla
                self.weather_service_errors.pop(city.strip().lower(), None)
                msg = f"Conexión con OpenWeather restaurada para {city.strip()}."
                self.log(msg)
                self.audit_event("WM_W", source_ip or "WM_W", "WEATHER_RESTORED", msg)
            prev_w = self.weather_status.get(clean_id)
            was_alert = clean_id in self.weather_alerts

            w_entry = {
                "city": city,
                "temp": temp,
                "condition": cond,
                "alert": bool(alert_active),
                "reason": reason,
                "timestamp": now_str
            }
            self.weather_status[clean_id] = w_entry

            if prev_w and prev_w.get("city") != city and city:
                self.log(f"Ubicación meteorológica de {clean_id} actualizada en WM_W: {city} ({temp:.2f}ºC, {cond})", ws_id=clean_id)

            if alert_active:
                prev_alert_entry = self.weather_alerts.get(clean_id)
                self.weather_alerts[clean_id] = dict(w_entry)

                # Solo auditar y emitir orden de parada al activarse la alerta o si cambió la razón/ciudad
                if not was_alert or (prev_alert_entry and prev_alert_entry.get("reason") != reason):
                    # Con un riego en curso (de un FO o manual) la WS no pasa todavía a Fuera de Servicio:
                    # el riego termina con normalidad y después queda bloqueada (enunciado, WM_W)
                    in_progress = (self.stations.get(clean_id) or {}).get("status") == STATUS_WATERING
                    effect = ("Riego en curso: terminará con normalidad y después la estación pasará a Fuera de "
                              "Servicio." if in_progress else "Pasando a Fuera de Servicio.")
                    self.audit_event(
                        entity=clean_id,
                        source_ip=source_ip or "WM_W",
                        action="WEATHER_ALERT",
                        description=f"Alerta climática en {city} ({temp:.2f}ºC, {cond}): {reason}",
                        details="Orden de parada enviada. " + (
                            "El riego en curso terminará con normalidad; después, fuera de servicio."
                            if in_progress else "Estación quedará fuera de servicio.")
                    )
                    self.log(f"ALERTA METEOROLÓGICA [{clean_id} - {city}]: {reason}. {effect}", ws_id=clean_id)

                st = self.stations.get(clean_id)
                if st:
                    if st["status"] == STATUS_WATERING:
                        if not st.get("pending_weather_stop"):
                            # Si se está realizando un riego, el mismo finalizará con normalidad
                            # y posteriormente pasará a fuera de servicio.
                            st["pending_weather_stop"] = True
                            self.log(f"Riego en curso en {clean_id} finalizará normalmente antes de pasar a Fuera de Servicio.", ws_id=clean_id)
                            self.send_ws_command(clean_id, "STOP", reason="WEATHER_ALERT")
                    elif st["status"] != STATUS_OUT_OF_SERVICE:
                        if st.get("pending_start"):
                            # Orden START aún sin confirmar: el riego no ha comenzado y no se autoriza.
                            # Si el Engine llegara a abrir la válvula, el BLOCK lo cierra y su FINISHED
                            # se registra indicando que se canceló por la alerta (sin "AUTORIZADO").
                            op, tx = st.get("operator"), st.get("transaction_id")
                            if tx:
                                now = time.time()
                                for old in [t for t, ts in self._weather_cancelled_tx.items() if now - ts > 3600]:
                                    self._weather_cancelled_tx.pop(old, None)
                                self._weather_cancelled_tx[tx] = now
                            self.notify_operator(op, "DENY", clean_id,
                                                 f"DENEGADO: alerta climática en {clean_id} ({reason}) antes de iniciarse el riego")
                            st["pending_start"] = False
                            st["pending_since"] = None
                            st["operator"] = None
                            st["transaction_id"] = None
                        self.set_station_status(clean_id, STATUS_OUT_OF_SERVICE)
                        self.send_ws_command(clean_id, "BLOCK")
            else:
                if was_alert:
                    self.weather_alerts.pop(clean_id, None)
                    self.audit_event(
                        entity=clean_id,
                        source_ip=source_ip or "WM_W",
                        action="WEATHER_NORMAL",
                        description=f"Cancelación de alerta en {city} ({temp:.2f}ºC, {cond}). Clima favorable restaurado.",
                        details="Alerta cancelada: vuelve a servicio si su Monitor está conectado y no hay otro bloqueo."
                    )
                    self.log(f"Clima favorable restaurado para {clean_id} ({city}). Alerta cancelada.", ws_id=clean_id)
                    st = self.stations.get(clean_id)
                    if st:
                        was_pending_stop = bool(st.pop("pending_weather_stop", None))
                        if (was_pending_stop and st["status"] == STATUS_WATERING and not st.get("keys_revoked")
                                and not st.get("central_block")):
                            # El riego sigue en curso: se anula el bloqueo climático pendiente del Engine
                            # (ACTIVATE no interrumpe el riego) y la WS seguirá REGANDO hasta que termine.
                            self.send_ws_command(clean_id, "ACTIVATE")
                            self.log("Alerta cancelada durante el riego: al terminar, la estación seguirá en servicio",
                                     ws_id=clean_id)
                        elif st.get("keys_revoked"):
                            pass  # Claves revocadas: no se restaura hasta la nueva autenticación
                        elif st.get("central_block"):
                            self.log("Clima favorable, pero la estación sigue FUERA DE SERVICIO por bloqueo "
                                     "manual de CENTRAL (requiere activación)", ws_id=clean_id)
                        elif st["status"] == STATUS_OUT_OF_SERVICE:
                            # Solo vuelve a servicio con Monitor conectado y clave vigente (misma regla que
                            # una activación): sin Monitor queda DESCONECTADA; sin Engine operativo, en FUGA.
                            # Nunca se inicia un riego: solo se desbloquea el Engine (ACTIVATE).
                            if clean_id not in self.station_sockets:
                                self.set_station_status(clean_id, STATUS_OFFLINE)
                            elif clean_id not in self.station_keys:
                                self.log("Clima favorable, pero la estación no tiene clave vigente: sigue FUERA DE "
                                         "SERVICIO", ws_id=clean_id)
                            else:
                                st.pop("engine_weather_blocked", None)
                                self.send_ws_command(clean_id, "ACTIVATE")
                                self.set_station_status(clean_id, STATUS_AVAILABLE if st.get("engine_ok")
                                                        else STATUS_LEAK)
                        elif st["status"] == STATUS_LEAK:
                            # La fuga cortó un riego con la alerta climática pendiente: el Engine quedó
                            # bloqueado. Se levanta el bloqueo climático (ACTIVATE); la WS sigue en FUGA y el
                            # Engine no admite riegos mientras dure la avería.
                            if (st.pop("engine_weather_blocked", False) and clean_id in self.station_sockets
                                    and clean_id in self.station_keys):
                                self.send_ws_command(clean_id, "ACTIVATE")
                            self.log("Clima favorable, pero la estación sigue en FUGA hasta que se resuelva la avería",
                                     ws_id=clean_id)

    # --------------------------------------------------------------------------
    # LOGGING Y NOTIFICACIONES
    # este bloque se encarga de registrar lo que sucede en Central y de enviar
    # notificaciones a los otros componentes mediante kafka
    # --------------------------------------------------------------------------

    # registra lo que ocurre en central (ej: registro de una estación, cambio de estado,
    # error de comunicación, etc.) genera un mensaje con la hora (y si corresponde el id
    # de la estación) y lo guarda en memoria para el panel, la web y las consolas.
    def log(self, message: str, ws_id: Optional[str] = None):
        timestamp = datetime.now().strftime("%H:%M:%S")
        prefix = f"[{timestamp}]"
        if ws_id:
            prefix += f" [{ws_id}]"
        formatted_log = f"{prefix} {message}"
        print(formatted_log, flush=True)

        with self.lock:
            self.recent_logs.append({
                "time": timestamp,
                "ws": ws_id or "CENTRAL",
                "message": message
            })
            # únicamente conserva los últimos 50 mensajes en memoria.
            # Cuando supera esa cantidad, elimina el más antiguo
            if len(self.recent_logs) > 50:
                self.recent_logs.pop(0)


    # Permite que central envíe info a un operario a través de kafka (tópico fo_replies)
    # y a la pantalla de central. Ej: si un FO solicita un riego, Central puede usar
    # esta función para enviarle un mensaje de confirmación o denegación.
    def notify_operator(self, op: str, typ: str, ws_id: str, msg: str, quiet: bool = False, **extra):
        """Envía notificación al operario de campo vía Kafka (Tópico fo_replies) y a la pantalla de Central."""
        if not quiet and msg:
            self.log(f"-> Operario {op}: {msg}", ws_id=ws_id)
        if op and op not in ("CENTRAL", "MANUAL"):
            payload = {
                "op": op,
                "type": typ,
                "ws": ws_id,
                "msg": msg,
                "timestamp": time.time(),
                **extra
            }
            send_kafka(self.producer, TOPIC_REPLIES, payload)

    #permite que Central envíe órdenes a los Engine de las estaciones mediante Kafka,
    #utilizando el tópico ws_commands.
    def send_ws_command(self, ws_id: str, cmd: str, **extra) -> bool:
        """Envía una orden al motor de la estación vía Kafka (Tópico ws_commands), cifrada y
        autenticada con la clave simétrica de esa WS. Sin clave vigente (no autenticada o claves
        revocadas) la orden no se envía: el Engine no podría ni debería aceptarla."""
        payload = {"cmd": cmd, "timestamp": time.time(), **extra}
        with self.kafka_cmd_lock:
            key = self.station_keys.get(ws_id)
            if key:
                # Número de secuencia y envío bajo el mismo cerrojo: el orden en Kafka es el de los seq
                seq = next_kafka_seq(self._cmd_seq.get(ws_id, 0))
                self._cmd_seq[ws_id] = seq
                message = seal_kafka_message(key, KAFKA_KIND_COMMAND, ws_id, payload, seq)
                sent = send_kafka(self.producer, TOPIC_COMMANDS, message)
        if key:
            if not sent:
                self._audit_throttled(ws_id, "CENTRAL", "KAFKA_SEND_ERROR", cmd,
                                      f"Error al publicar la orden {cmd} para {ws_id} en Kafka (ws_commands)")
            return sent
        self.log(f"Orden {cmd} NO enviada al Engine: la estación no tiene clave simétrica vigente", ws_id=ws_id)
        self._audit_kafka_reject(ws_id, "SIN_CLAVE", f"Orden {cmd} no enviada a {ws_id}: sin clave simétrica vigente.",
                                 action="KAFKA_CMD_NOT_SENT")
        return False

    def _ack_finished(self, ws_id: str, tx_id: str):
        """Confirma al Engine que su FINISHED quedó registrado. Sin clave vigente (p. ej. claves
        revocadas) se omite sin registrarlo como error: el Engine lo conserva y lo reenviará con la
        clave nueva tras re-autenticarse, y entonces se confirmará."""
        if self.station_keys.get(ws_id):
            self.send_ws_command(ws_id, "ACK_FINISHED", transaction_id=tx_id)

    def _audit_throttled(self, entity: str, source_ip: str, action: str, reason: str, description: str,
                         interval: float = 30.0) -> bool:
        """Audita un evento repetitivo (rechazos, errores) como máximo una vez cada 'interval' s por
        entidad, acción y motivo, indicando cuántos se omitieron. Devuelve True si se registró."""
        now = time.time()
        key = (entity, action, reason)
        with self.lock:
            if key not in self._kafka_reject_audit and len(self._kafka_reject_audit) >= 500:
                self._kafka_reject_audit.pop(next(iter(self._kafka_reject_audit)))
            entry = self._kafka_reject_audit.setdefault(key, [0.0, 0])
            if now - entry[0] < interval:
                entry[1] += 1
                return False
            omitted = entry[1]
            entry[0], entry[1] = now, 0
        details = f"Motivo: {reason}"
        if omitted:
            details += f" | {omitted} mensajes similares omitidos en los últimos {int(interval)} s"
        self.audit_event(entity, source_ip, action, description, details)
        return True

    def _audit_kafka_reject(self, ws_id: str, reason: str, description: str,
                            action: str = "KAFKA_REJECTED", interval: float = 30.0):
        """Audita un mensaje Kafka rechazado (origen: el Monitor de la WS) o una orden no enviada
        (origen: CENTRAL), limitando la frecuencia."""
        entity = ws_id if ws_id in self.stations else "DESCONOCIDA"
        source = "CENTRAL" if action != "KAFKA_REJECTED" else (
            self._ws_origin(entity) if entity != "DESCONOCIDA" else "DESCONOCIDO")
        if self._audit_throttled(entity, source, action, reason, description, interval) and action == "KAFKA_REJECTED":
            self.log(f"{description} (Motivo: {reason})", ws_id=entity if entity != "DESCONOCIDA" else None)

    def _process_kafka_event(self, message) -> None:
        """Descifra y valida un mensaje de ws_events antes de procesarlo. Rechaza los mensajes en
        claro, manipulados, cifrados con otra clave (anterior o revocada), de otra WS o repetidos.
        El último 'seq' se actualiza solo tras procesar con éxito (permite reintentar tras un fallo)."""
        ws_id = str(message.get("ws", "")).strip().upper() if isinstance(message, dict) else ""
        key = self.station_keys.get(ws_id)
        if not key:
            self._audit_kafka_reject(ws_id, "SIN_CLAVE",
                                     f"Evento Kafka de {ws_id or '?'} rechazado: no hay clave simétrica vigente.")
            return
        inner, reason = open_kafka_message(key, message, KAFKA_KIND_EVENT, ws_id)
        if inner is None:
            if reason in ("CLAVE_O_INTEGRIDAD", "NO_CIFRADO", "FORMATO"):
                desc = f"Imposible conectar con {ws_id}. Mensajes no comprensibles en Kafka ({reason})."
            else:
                desc = f"Evento Kafka de {ws_id} rechazado: {reason}."
            self._audit_kafka_reject(ws_id, reason, desc)
            return
        seq = inner["seq"]
        if seq <= self._evt_seq.get(ws_id, 0):
            self._audit_kafka_reject(ws_id, "REPETIDO", f"Evento Kafka de {ws_id} rechazado: mensaje repetido o antiguo.")
            return
        self.handle_ws_event(inner)
        with self.lock:
            if self.station_keys.get(ws_id) == key:
                self._evt_seq[ws_id] = max(seq, self._evt_seq.get(ws_id, 0))

    #actualiza el estado de una estación
    def set_station_status(self, ws_id: str, new_status: str):
        with self.lock:
            if ws_id in self.stations:
                old_status = self.stations[ws_id]["status"]
                self.stations[ws_id]["status"] = new_status
                self._update_station_db(ws_id, status=new_status)
                if old_status != new_status:
                    self.log(f"Estado cambiado: {old_status} -> {new_status}", ws_id=ws_id)
                    self.audit_event(ws_id, self._ws_origin(ws_id), "STATUS_CHANGE",
                                     f"Cambio de situación de {ws_id}: {old_status} -> {new_status}")

    # --------------------------------------------------------------------------
    # SERVIDOR DE SOCKETS (COMUNICACIÓN CON WM_WS_M)
    # --------------------------------------------------------------------------

    def _init_tls_context(self) -> ssl.SSLContext:
        """Prepara el contexto TLS de servidor del canal con los monitores.
        Genera el certificado autofirmado si no existe o si no cubre los SAN configurados.
        Si no es posible, lanza una excepción: no existe alternativa sin cifrar."""
        if ensure_tls_certificate(self.tls_cert, self.tls_key, "WM_Central", self.tls_san):
            self.log(f"Certificado TLS de Central generado en {self.tls_cert} (válido para: {', '.join(self.tls_san)}). "
                     f"Copie este certificado a los Monitores (WM_WS_M) para que validen a Central.")
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(self.tls_cert, self.tls_key)
        return ctx

    def _wrap_station_tls(self, conn: socket.socket, client_ip: str):
        """Negocia TLS con el Monitor recién conectado. Devuelve el socket cifrado o None si el
        cliente no completa el handshake (conexión en claro, certificado rechazado, timeout...)."""
        conn.settimeout(10.0)
        try:
            return self._tls_ctx.wrap_socket(conn, server_side=True)
        except (ssl.SSLError, OSError) as exc:
            reason = getattr(exc, "reason", None) or str(exc) or exc.__class__.__name__
            self.audit_event(
                "DESCONOCIDA", client_ip, "TLS_FAILED",
                f"Conexión rechazada desde {client_ip}: no se completó el handshake TLS con Central.",
                f"Motivo: {reason}"
            )
            self.log(f"Conexión rechazada desde {client_ip}: TLS no negociado ({reason})")
            try:
                conn.close()
            except OSError:
                pass
            return None

    #escuchar conexiones de monitores
    def run_socket_server(self):
        # Canal cifrado obligatorio: si el contexto TLS no se puede preparar, no se abre el puerto
        if self._tls_ctx is None:
            self._tls_ctx = self._init_tls_context()
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("0.0.0.0", self.socket_port))
        server.listen(10)
        self.log(f"Servidor de Sockets TLS escuchando en puerto {self.socket_port} para monitores (WM_WS_M)")

        while self.running:
            try:
                conn, addr = server.accept()
                threading.Thread(target=self._handle_station_socket, args=(conn, addr), daemon=True).start()
            except OSError:
                break

    # recibe la solicitud de un monitor, la procesa,
    # la autentica y actualiza los datos
    def _handle_station_socket(self, conn: socket.socket, addr):
        station_id = None
        client_ip = addr[0] if addr else "desconocida"
        # TLS dentro del hilo de la conexión para que un cliente lento no bloquee el accept()
        conn = self._wrap_station_tls(conn, client_ip)
        if conn is None:
            return
        try:
            server_handshake(conn)
            conn.settimeout(15.0)  # Si no hay mensajes o PING en 15s, se considera desconectada

            def socket_handler(raw_msg: str) -> str:
                nonlocal station_id
                incoming_was_encrypted = False

                # Soporte de descifrado simétrico (Release 2)
                if is_encrypted(raw_msg):
                    incoming_was_encrypted = True
                    if not station_id:
                        return "STATUS#KO#No autenticado"
                    sym_key = self.station_keys.get(station_id)
                    if not sym_key:
                        self.audit_event(
                            station_id, client_ip, "REJECTED_REVOKED",
                            f"Mensaje de {station_id} rechazado: claves simétricas revocadas por Central."
                        )
                        return "STATUS#REVOKED#Claves simetricas revocadas por Central. Se requiere re-autenticacion"

                    decrypted = decrypt_message(sym_key, raw_msg)
                    if decrypted is None:
                        self._channel_integrity_failed(station_id, client_ip)
                        return "STATUS#KO#Fallo de integridad o clave invalida: Mensajes no comprensibles"
                    self._channel_integrity_restored(
                        station_id, client_ip, "mensajes descifrados correctamente con la clave vigente")
                    raw_msg = decrypted

                parts = raw_msg.strip().split("#")
                cmd = parts[0].upper()

                # Registro y autenticación inicial
                if cmd in ("REGISTRO", "AUTH") and len(parts) >= 2:
                    st_id = parts[1].strip().upper()
                    # Formato único admitido: AUTH#<ws_id>#<credencial>#<ubicacion>
                    # (REGISTRO#<ws_id>#<ubicacion> de la Release 1 ya no autentica: falta la credencial)
                    cred = parts[2].strip() if (cmd == "AUTH" and len(parts) >= 4) else ""
                    location = parts[3].strip() if (cmd == "AUTH" and len(parts) >= 4) else "Ubicación desconocida"

                    if not cred:
                        self.audit_event(
                            st_id, client_ip, "AUTH_FAILED",
                            f"Autenticación DENEGADA para {st_id}: solicitud sin credencial del Registry.",
                            f"Comando recibido: {cmd}"
                        )
                        self.log(f"Autenticación DENEGADA para {st_id}: solicitud sin credencial", ws_id=st_id)
                        return ("STATUS#KO#INVALID_CREDENTIAL#Autenticacion denegada: se requiere la credencial "
                                "emitida por WM_Registry")

                    cred_fp = key_fingerprint(cred)
                    # 1º La revocación prevalece sobre cualquier otro motivo: una credencial invalidada por
                    # la revocación de claves recibe siempre REVOKED (aunque además haya caducado), de modo
                    # que el Monitor nunca la renueva automáticamente y solo se recupera con la opción 'k'.
                    revoked_resp = self._reject_if_revoked_credential(st_id, cred_fp, client_ip)
                    if revoked_resp:
                        return revoked_resp

                    # 2º Credencial de una sesión sustituida por una transferencia de la identidad a otro
                    # equipo: respuesta específica para que el Monitor antiguo deje de reintentar.
                    transferred_resp = self._reject_if_transferred_credential(st_id, cred_fp, client_ip)
                    if transferred_resp:
                        return transferred_resp

                    # 3º Verificación obligatoria contra WM_Registry (Release 2), fuera del lock global
                    # para no bloquear la Central mientras se consulta el Registry.
                    self._auth_epoch.value = 0
                    reg_reason = self.check_registry_credential(st_id, cred)
                    reg_epoch = int(getattr(self._auth_epoch, "value", 0) or 0)
                    if reg_reason != "VALID":
                        return self._deny_registry_auth(st_id, client_ip, reg_reason)

                    with self.lock:
                        st_prev = self.stations.get(st_id)
                        # Se repite la comprobación bajo el lock: la revocación pudo producirse mientras
                        # se consultaba el Registry
                        revoked_resp = self._reject_if_revoked_credential(st_id, cred_fp, client_ip)
                        if revoked_resp:
                            return revoked_resp

                        # Generamos clave de cifrado simétrico ÚNICA para esta WS
                        sym_key = generate_symmetric_key()
                        self.station_keys[st_id] = sym_key
                        self._evt_seq.pop(st_id, None)  # los eventos con la clave anterior dejan de valer
                        # Clave nueva: el canal cifrado deja de estar en fallo (si lo estaba)
                        self._channel_integrity_restored(st_id, client_ip, "nueva clave simétrica tras re-autenticación")

                        station_id = st_id
                        old_sock = self.station_sockets.get(st_id)
                        if old_sock is not None and old_sock is not conn:
                            # Solo se despierta al hilo que atiende la conexión anterior: shutdown() corta
                            # el socket sin liberar su descriptor, y ese hilo lo cierra en su 'finally'.
                            # Cerrarlo aquí (close) liberaría el descriptor mientras el otro hilo aún lo
                            # usa; el sistema podría reasignarlo (p. ej. a central.db) y el hilo antiguo
                            # escribiría en él, corrompiendo SQLite.
                            try:
                                old_sock.shutdown(socket.SHUT_RDWR)
                            except (OSError, ValueError):
                                pass  # ya desconectado o cerrado por su hilo: nada que hacer
                        self.station_sockets[st_id] = conn

                        if st_id not in self.stations:
                            self.stations[st_id] = {
                                "id": st_id,
                                "location": location,
                                "status": STATUS_OFFLINE,
                                "flow": 0.0,
                                "vol": 0.0,
                                "operator": None,
                                "start_time": None,
                                "transaction_id": None,
                                "pending_start": False,
                                "pending_since": None,
                                "engine_ok": False,
                                "engine_reason": "Engine no conectado al Monitor",
                                "last_active": time.time(),
                            }
                            self._update_station_db(st_id, location=location, status=STATUS_OFFLINE)

                        st = self.stations[st_id]
                        st["location"] = location
                        st["last_active"] = time.time()
                        st["engine_ok"] = False
                        st["engine_reason"] = "Engine no conectado al Monitor"

                        prev_fp = self._last_cred_fp.get(st_id)
                        prev_ip = self._station_ip.get(st_id)
                        identity_moved = reg_epoch > self._session_epoch.get(st_id, 0)
                        if identity_moved:
                            # Primera autenticación tras una recuperación/transferencia: la credencial de la
                            # sesión anterior queda marcada como sustituida (su Monitor recibirá TRANSFERRED)
                            if prev_fp and not hmac.compare_digest(prev_fp, cred_fp):
                                self._superseded_fp[st_id] = prev_fp
                        if reg_epoch >= self._session_epoch.get(st_id, 0):
                            self._session_epoch[st_id] = reg_epoch
                        if self._superseded_fp.get(st_id) and hmac.compare_digest(self._superseded_fp[st_id], cred_fp):
                            self._superseded_fp.pop(st_id, None)  # vuelve a ser la vigente (no debería ocurrir)
                        self._last_cred_fp[st_id] = cred_fp
                        self._station_ip[st_id] = client_ip
                        # La credencial acaba de ser verificada contra WM_Registry: reflejar alta de inmediato
                        self.registry_registered[st_id] = True
                        if self.registry_available is None:
                            self.registry_available = True
                            self.registry_checked_at = datetime.now().strftime("%H:%M:%S")
                        if st.pop("keys_revoked", False):
                            # Nueva autenticación tras revocación: nuevas claves y vuelta al servicio,
                            # salvo que ya estuviera fuera de servicio por otro motivo.
                            keep_oos = self._keep_oos_after_reauth(st_id, st.get("central_block", False))
                            self._revoked_cred_fp.pop(st_id, None)
                            self.audit_event(
                                st_id, client_ip, "KEY_RENEWED",
                                f"Estación {st_id} re-autenticada tras revocación: nueva clave simétrica emitida.",
                                "Se mantiene FUERA DE SERVICIO (bloqueo previo)" if keep_oos else "Vuelve a servicio"
                            )
                        else:
                            keep_oos = st["status"] == STATUS_OUT_OF_SERVICE
                        if not keep_oos:
                            # Vuelve a servicio: sin bloqueo manual vigente (como en la Release 1,
                            # una WS que se reconecta tras desconectarse no conserva el bloqueo)
                            st["central_block"] = False
                            self.set_station_status(st_id, STATUS_LEAK)

                        self._update_station_db(
                            st_id,
                            location=location,
                            status=st["status"]
                        )
                        self._save_security_state(st_id)

                        if identity_moved:
                            self.audit_event(
                                st_id, client_ip, "IDENTITY_TRANSFERRED",
                                f"Estación {st_id} autenticada con una identidad recuperada/transferida en "
                                f"WM_Registry (epoch {reg_epoch}). La sesión y la credencial anteriores quedan invalidadas.",
                                f"IP anterior: {prev_ip or 'desconocida'} | IP nueva: {client_ip}"
                            )
                        self.audit_event(
                            st_id, client_ip, "AUTH_SUCCESS",
                            f"Estación {st_id} AUTENTICADA con éxito en Central. Clave simétrica única generada.",
                            f"Ubicación: {location}"
                        )
                        self.log(
                            f"Estación {st_id} conectada y AUTENTICADA: estado {st['status']}. Clave simétrica única asignada.",
                            ws_id=st_id
                        )
                        is_blocked = st["status"] == STATUS_OUT_OF_SERVICE

                    suffix = "#BLOCKED" if is_blocked else ""
                    # Se devuelve la clave simétrica única a la estación (Release 2)
                    return f"STATUS#OK#{sym_key}#Estacion {st_id} autenticada correctamente{suffix}"

                if not station_id:
                    return "STATUS#KO#No autenticado"

                # Comprobar si las claves fueron revocadas
                sym_key = self.station_keys.get(station_id)
                if not sym_key:
                    return "STATUS#REVOKED#Claves revocadas. Se requiere re-autenticacion"

                # Tras la autenticación todo mensaje operativo debe llegar cifrado con la clave de la WS:
                # uno en claro no se procesa (ni cuenta como latido). La sesión no se corta: los
                # siguientes mensajes cifrados se atienden con normalidad.
                if not incoming_was_encrypted:
                    return self._reject_plaintext_message(station_id, client_ip, cmd)

                def make_reply(reply_text: str) -> str:
                    if incoming_was_encrypted and sym_key:
                        return encrypt_message(sym_key, reply_text)
                    return reply_text

                # Comprobación de latido (Keepalive / Heartbeat)
                if cmd == "PING":
                    with self.lock:
                        st = self.stations.get(station_id)
                        if st:
                            st["last_active"] = time.time()
                            if len(parts) >= 3:
                                health_state = parts[2].strip().upper()
                                reason_code = parts[3].strip().upper() if len(parts) >= 4 else "LEAK"
                                if health_state == "KO":
                                    reason_text = self._format_leak_reason(reason_code)
                                    st["engine_ok"] = False
                                    st["engine_reason"] = reason_text
                                    if st["status"] == STATUS_AVAILABLE:
                                        self.set_station_status(station_id, STATUS_LEAK)
                                        self.audit_event(station_id, client_ip, "LEAK_ALERT", f"Pase a FUGA: {reason_text}")
                                        self.log(f"Estación pasa a FUGA: {reason_text}", ws_id=station_id)
                                elif health_state == "OK":
                                    st["engine_ok"] = True
                                    st["engine_reason"] = "OK"
                                    if st["status"] == STATUS_LEAK:
                                        if station_id in self.weather_alerts:
                                            self.audit_event(station_id, client_ip, "FIXED_INCIDENCE",
                                                             "Engine operativo. Sigue FUERA DE SERVICIO por alerta climática.")
                                            self.log("Avería resuelta, pero sigue la alerta climática: la estación "
                                                     "queda FUERA DE SERVICIO", ws_id=station_id)
                                        else:
                                            self.audit_event(station_id, client_ip, "RESTORED", "Engine operativo. Estación DISPONIBLE.")
                                            self.log("Engine operativo confirmado. Estación disponible de nuevo.", ws_id=station_id)
                                        self._resolve_leak_locked(station_id, st)
                            is_blocked = st["status"] == STATUS_OUT_OF_SERVICE
                        else:
                            is_blocked = False
                    rep = "OK#BLOCKED" if is_blocked else "OK"
                    return make_reply(rep)

                # Detección de avería / fuga reportada por el monitor
                if cmd == "LEAK":
                    reason_code = parts[2].strip().upper() if len(parts) >= 3 else "LEAK"
                    reason_text = self._format_leak_reason(reason_code)
                    with self.lock:
                        st = self.stations.get(station_id)
                        if st:
                            st["engine_ok"] = False
                            st["engine_reason"] = reason_text
                            self.audit_event(station_id, client_ip, "LEAK_INCIDENCE", f"Avería/fuga reportada: {reason_text}")
                            if st["status"] == STATUS_OUT_OF_SERVICE:
                                causa = ("alerta climática" if station_id in self.weather_alerts
                                         and not st.get("central_block") else "bloqueo de CENTRAL")
                                self.log(
                                    f"Incidencia reportada ({reason_text}); se mantiene en FUERA DE SERVICIO por {causa}",
                                    ws_id=station_id
                                )
                                return make_reply("OK#BLOCKED")

                            was_watering = st["status"] == STATUS_WATERING
                            self.set_station_status(station_id, STATUS_LEAK)
                            self.log(f"¡AVERÍA / FUGA DETECTADA! ({reason_text})", ws_id=station_id)
                            if was_watering:
                                self._mark_leak_cut_weather_block(station_id, st)
                                op_interrupted = st["operator"]
                                vol_interrupted = st["vol"]
                                start_interrupted = st["start_time"] or datetime.now().isoformat()
                                tx_interrupted = st.get("transaction_id") or f"{station_id}-{op_interrupted or 'MANUAL'}-{uuid.uuid4().hex[:12]}"
                                st["transaction_id"] = tx_interrupted
                                st["interrupted_watering"] = {
                                    "op": op_interrupted,
                                    "vol": vol_interrupted,
                                    "start_time": start_interrupted,
                                    "transaction_id": tx_interrupted,
                                    "ts": time.time(),
                                }
                                self.notify_operator(op_interrupted, "STEP", station_id,
                                                     "Fuga detectada: RIEGO INTERRUMPIDO INMEDIATAMENTE")
                                self.send_ws_command(station_id, "STOP", reason="LEAK")
                                threading.Thread(
                                    target=self._finalize_interrupted_if_unreported,
                                    args=(station_id, st["interrupted_watering"]["ts"]),
                                    daemon=True
                                ).start()
                    return make_reply("OK")

                # Avería resuelta
                if cmd in ("FIXED", "OK_LEAK"):
                    with self.lock:
                        st = self.stations.get(station_id)
                        if st:
                            st["engine_ok"] = True
                            st["engine_reason"] = "OK"
                            self.audit_event(station_id, client_ip, "FIXED_INCIDENCE", "Avería resuelta comunicada por Monitor.")
                            if st["status"] == STATUS_OUT_OF_SERVICE:
                                self.send_ws_command(station_id, "BLOCK")
                                if station_id in self.weather_alerts and not st.get("central_block"):
                                    motivo = "hasta que se cancele la alerta climática"
                                else:
                                    motivo = "hasta orden de activación"
                                self.log(
                                    f"Engine operativo detectado; la estación se mantiene en FUERA DE SERVICIO {motivo}",
                                    ws_id=station_id
                                )
                                return make_reply("OK#BLOCKED")
                            if st["status"] == STATUS_LEAK:
                                last_leak = st.pop("last_leak_summary", None)
                                still_blocked = station_id in self.weather_alerts
                                destino = ("Sigue FUERA DE SERVICIO por alerta climática." if still_blocked
                                           else "Estación disponible de nuevo.")
                                if last_leak:
                                    self.log(
                                        f"Avería de fuga RESUELTA. Estado final del riego previo: "
                                        f"{last_leak['vol']:.2f} L en {last_leak['dur']} s (Op: {last_leak['op']}). "
                                        f"{destino}",
                                        ws_id=station_id
                                    )
                                else:
                                    self.log(f"Avería de fuga RESUELTA. {destino}", ws_id=station_id)
                                self._resolve_leak_locked(station_id, st)
                                if still_blocked:
                                    return make_reply("OK#BLOCKED")
                    return make_reply("OK")

                return make_reply("STATUS#KO#Comando no reconocido")

            while self.running:
                serve_one_socket(conn, socket_handler)

        except (OSError, ConnectionError):
            pass
        finally:
            conn.close()
            if station_id and self.running:
                with self.lock:
                    if self.station_sockets.get(station_id) == conn:
                        del self.station_sockets[station_id]
                        st = self.stations.get(station_id)

                        if st:
                            st["pending_start"] = False
                            st["pending_since"] = None
                            st["engine_ok"] = False
                            st["engine_reason"] = "Monitor desconectado"
                            if st["status"] == STATUS_WATERING:
                                op_disc = st["operator"]
                                vol_disc = st["vol"]
                                start_disc = st["start_time"] or datetime.now().isoformat()
                                tx_disc = st.get("transaction_id") or f"{station_id}:{op_disc or 'MANUAL'}:{start_disc}:MONITOR_DOWN"
                                self.send_ws_command(station_id, "STOP", reason="MONITOR_DOWN")
                                inserted = self._record_watering_history(
                                    ws_id=station_id,
                                    op_id=op_disc or "MANUAL",
                                    start_time=start_disc,
                                    end_time=datetime.now().isoformat(),
                                    total_vol=vol_disc,
                                    duration_sec=0,
                                    reason="MONITOR_DOWN",
                                    transaction_id=tx_disc,
                                )
                                if inserted:
                                    self.notify_operator(
                                        op_disc, "SUMMARY", station_id,
                                        f"Estación DESCONECTADA súbitamente: riego interrumpido ({vol_disc:.2f} L consumidos)",
                                        total_vol=vol_disc, duration=0, reason="MONITOR_DOWN",
                                        transaction_id=tx_disc
                                    )
                            st["operator"] = None
                            st["transaction_id"] = None
                            st["flow"] = 0.0
                            st["vol"] = 0.0
                            if st.get("keys_revoked"):
                                self.log("Conexión de socket cerrada con claves revocadas: estación FUERA DE SERVICIO "
                                         "hasta nueva autenticación", ws_id=station_id)
                            else:
                                self.set_station_status(station_id, STATUS_OFFLINE)
                                self.log("Conexión de socket cerrada: estación DESCONECTADA", ws_id=station_id)

    def _finalize_interrupted_if_unreported(self, ws_id: str, interrupted_ts: float):
        """Si el Engine cayó abruptamente (p. ej. muerte de proceso) y no envió FINISHED tras LEAK,
        consolida el volumen acumulado en el historial y envía el SUMMARY al operario."""
        time.sleep(1.5)
        with self.lock:
            st = self.stations.get(ws_id)
            if not st:
                return
            info = st.get("interrupted_watering")
            if not info or info.get("ts") != interrupted_ts:
                return
            op_id = info.get("op")
            vol = float(info.get("vol", 0.0))
            start_iso = info.get("start_time") or datetime.now().isoformat()
            tx_id = info.get("transaction_id") or st.get("transaction_id") or f"{ws_id}:{op_id or 'MANUAL'}:{start_iso}:LEAK"
            try:
                dur = max(1, int((datetime.now() - datetime.fromisoformat(start_iso)).total_seconds()))
            except Exception:
                dur = 0

            inserted = self._record_watering_history(
                ws_id=ws_id,
                op_id=op_id or "MANUAL",
                start_time=start_iso,
                end_time=datetime.now().isoformat(),
                total_vol=vol,
                duration_sec=dur,
                reason="LEAK",
                transaction_id=tx_id,
            )
            st.pop("interrupted_watering", None)
            st["last_leak_summary"] = {
                "op": op_id or "MANUAL",
                "vol": vol,
                "dur": dur,
                "transaction_id": tx_id,
            }
            st["operator"] = None
            st["transaction_id"] = None
            st["flow"] = 0.0
            if inserted:
                summary_msg = f"Riego FINALIZADO (LEAK): {vol:.2f} L consumidos en {dur} s"
                self.notify_operator(
                    op_id, "SUMMARY", ws_id, summary_msg,
                    total_vol=vol, duration=dur, reason="LEAK",
                    transaction_id=tx_id
                )

    # --------------------------------------------------------------------------
    # GESTIÓN DE RIEGO (KAFKA: SOLICITUDES Y TELEMETRÍA)
    # --------------------------------------------------------------------------
    def request_watering(self, op: str, ws_id: str, duration: int, source_ip: str = "CENTRAL",
                         origin_note: str = ""):
        """Procesa una solicitud de riego (desde FO o desde CENTRAL). Soporta una WS o 'ALL'.
        Devuelve (True, mensaje) si se envió la orden de apertura o (False, motivo) si se denegó.
        Cada solicitud queda en la auditoría (WATERING_REQUEST) con su origen y resultado."""
        ok, msg = self._request_watering(op, ws_id, duration, source_ip, origin_note)
        if ws_id.strip().upper() != "ALL":   # con ALL ya se audita cada estación por separado
            self.audit_event(
                op.strip().upper() or "DESCONOCIDO", source_ip, "WATERING_REQUEST",
                f"Solicitud de riego de {op.strip().upper()} para {ws_id.strip().upper()} ({duration} s): "
                f"{'AUTORIZADA' if ok else 'DENEGADA'}",
                msg + (f" | {origin_note}" if origin_note else ""))
        return ok, msg

    def _request_watering(self, op: str, ws_id: str, duration: int, source_ip: str, origin_note: str):
        op = op.strip().upper()
        ws_id = ws_id.strip().upper()
        if ws_id == "ALL":
            with self.lock:
                targets = list(self.stations.keys())
            sent = [t for t in targets if self.request_watering(op, t, duration, source_ip, origin_note)[0]]
            return bool(sent), f"Orden de riego enviada a {len(sent)} de {len(targets)} estaciones"

        with self.lock:
            self.notify_operator(op, "STEP", ws_id, f"Petición de riego recibida para {ws_id}")

            # 1. Validar operario
            if op != "CENTRAL":
                with self._get_db() as db:
                    registered = db.execute("SELECT 1 FROM operators WHERE id = ?", (op,)).fetchone()
                    if not registered:
                        msg = f"DENEGADO: El operario '{op}' no está registrado en CENTRAL"
                        self.notify_operator(op, "DENY", ws_id, msg)
                        return False, msg

            # 2. Validar estación
            st = self.stations.get(ws_id)
            if not st:
                msg = f"DENEGADO: La estación '{ws_id}' no existe en el sistema"
                self.notify_operator(op, "DENY", ws_id, msg)
                return False, msg

            # 3. Comprobar disponibilidad
            if st["pending_start"]:
                msg = "DENEGADO: La estación tiene una solicitud de riego pendiente de confirmación"
                self.notify_operator(op, "DENY", ws_id, msg)
                return False, msg

            if st["status"] != STATUS_AVAILABLE:
                motivo = f"estación no disponible ({st['status']})"
                if st["status"] == STATUS_WATERING:
                    motivo = f"ya está regando para el operario {st.get('operator')}"
                elif st["status"] == STATUS_LEAK:
                    motivo = "presenta una fuga detectada"
                elif st["status"] == STATUS_OUT_OF_SERVICE:
                    motivo = ("está fuera de servicio por alerta climática" if ws_id in self.weather_alerts
                              else "está fuera de servicio por claves revocadas" if st.get("keys_revoked")
                              else "está fuera de servicio por orden central")
                elif st["status"] == STATUS_OFFLINE:
                    motivo = "está desconectada de la red"
                self.notify_operator(op, "DENY", ws_id, f"DENEGADO: {motivo}")
                return False, f"DENEGADO: {motivo}"

            # El estado operativo es DISPONIBLE, pero el canal cifrado con la WS falla: la orden de
            # riego no se podría entender en la estación, así que se deniega en el acto
            if ws_id in self._integrity_failed_ws:
                msg = (f"DENEGADO: WS {ws_id} no disponible. Imposible conectar con {ws_id}. "
                       f"Mensajes no comprensibles")
                self.notify_operator(op, "DENY", ws_id, msg)
                return False, msg

            # 4. Autorizar e iniciar

            self.notify_operator(
                op, "STEP", ws_id,
                "Estación disponible. Enviando orden de apertura de electroválvula..."
            )

            tx_id = f"{ws_id}-{op}-{uuid.uuid4().hex[:12]}"
            st["pending_start"] = True
            st["pending_since"] = time.time()
            st["operator"] = op
            st["transaction_id"] = tx_id

            self.send_ws_command(ws_id, "START", op=op, duration=duration, transaction_id=tx_id)
            threading.Thread(
                target=self.check_watering_timeout,
                args=(ws_id, st["pending_since"]),
                daemon=True
            ).start()
            return True, f"Orden de riego enviada a {ws_id} (transaction_id={tx_id})"

    def check_watering_timeout(self, ws_id: str, request_time: float):
        """Cancela una solicitud si el Engine no confirma en 10 segundos."""
        time.sleep(10)

        with self.lock:
            st = self.stations.get(ws_id)

            if not st or not st["pending_start"]:
                return

            if st["pending_since"] != request_time:
                return

            st["pending_start"] = False
            st["pending_since"] = None
            op = st["operator"]
            st["operator"] = None
            st["transaction_id"] = None

            self.notify_operator(
                op, "DENY", ws_id,
                "DENEGADO: El Engine no confirmó el inicio del riego en 10 segundos"
            )
            self.audit_event(ws_id, "CENTRAL", "WATERING_TIMEOUT",
                             f"Riego de {op} en {ws_id} cancelado: el Engine no confirmó el inicio en 10 s")

    def handle_ws_event(self, ev: dict):
        """Procesa eventos y telemetría emitidos por el motor de la estación (WM_WS_E)."""
        if not isinstance(ev, dict):
            return
        ws_id = str(ev.get("ws", "")).strip().upper()
        ev_type = str(ev.get("type", "")).strip().upper()
        if not ws_id or ws_id not in self.stations:
            return

        with self.lock:
            st = self.stations[ws_id]
            if ev_type == "STARTED":
                if (
                    st["status"] in (STATUS_OFFLINE, STATUS_LEAK, STATUS_OUT_OF_SERVICE)
                    and not st["pending_start"]
                ):
                    if st["status"] == STATUS_OUT_OF_SERVICE:
                        self.send_ws_command(ws_id, "BLOCK")
                    else:
                        self.send_ws_command(ws_id, "STOP", reason="NOT_AVAILABLE")
                    return
                st["pending_start"] = False
                st["pending_since"] = None
                st["operator"] = ev.get("op", "MANUAL")
                st["transaction_id"] = (
                    ev.get("transaction_id")
                    or st.get("transaction_id")
                    or f"{ws_id}-{st['operator']}-{uuid.uuid4().hex[:12]}"
                )
                st["flow"] = 0.0
                st["vol"] = 0.0
                st["start_time"] = datetime.now().isoformat()

                self.set_station_status(ws_id, STATUS_WATERING)
                self.log(f"Riego iniciado en estación (operario: {st['operator']})", ws_id=ws_id)

                if st["operator"] != "MANUAL":
                    self.notify_operator(
                        st["operator"], "AUTH", ws_id,
                        f"AUTORIZADO: Riego iniciado en {ws_id}. Confirmación recibida del Engine",
                        transaction_id=st["transaction_id"]
                    )
            elif ev_type == "TELEMETRY":
                st["flow"] = float(ev.get("flow", 0.0))
                st["vol"] = float(ev.get("vol", 0.0))
                st["last_active"] = time.time()
                if ev.get("transaction_id") and not st.get("transaction_id"):
                    st["transaction_id"] = ev.get("transaction_id")
                # Notificar al operario asociado sin ensuciar el log general de CENTRAL
                self.notify_operator(st["operator"], "TELEMETRY", ws_id, "", quiet=True,
                                     flow=st["flow"], vol=st["vol"])

            elif ev_type == "FINISHED":
                interrupted_info = st.get("interrupted_watering")
                op_id = ev.get("op") or st["operator"] or (interrupted_info["op"] if interrupted_info else "MANUAL")
                total_vol = float(ev.get("vol", st["vol"]))
                dur = int(ev.get("dur", 0))
                reason = ev.get("reason", "OK")
                start_iso = (
                    st["start_time"]
                    or (interrupted_info["start_time"] if interrupted_info else None)
                    or datetime.now().isoformat()
                )
                tx_id = (
                    ev.get("transaction_id")
                    or st.get("transaction_id")
                    or (interrupted_info.get("transaction_id") if interrupted_info else None)
                )
                if not tx_id:
                    tx_id = f"{ws_id}:{op_id or 'MANUAL'}:{start_iso}:{reason}:{total_vol:.2f}:{dur}"

                # Si ya fue reportado por timeout de caída abrupta del Engine sin transaction_id, no duplicar
                if (
                    not ev.get("transaction_id")
                    and st.get("operator") is None
                    and interrupted_info is None
                    and st.get("last_leak_summary")
                    and reason == "LEAK"
                ):
                    return

                # 1. Guardar resultado en SQLite ANTES de confirmar procesamiento o notificar finalización
                inserted = self._record_watering_history(
                    ws_id=ws_id,
                    op_id=op_id or "MANUAL",
                    start_time=start_iso,
                    end_time=datetime.now().isoformat(),
                    total_vol=total_vol,
                    duration_sec=dur,
                    reason=reason,
                    transaction_id=tx_id,
                )
                engine_tx = ev.get("transaction_id")

                # FINISHED de una transacción anterior (duplicado o tardío) mientras hay otra en curso:
                # se registra en el historial pero nunca altera el estado del riego nuevo.
                active_tx = st.get("transaction_id")
                if engine_tx and active_tx and tx_id != active_tx:
                    if inserted:
                        self.notify_operator(
                            op_id, "SUMMARY", ws_id,
                            f"Riego FINALIZADO ({reason}): {total_vol:.2f} L consumidos en {dur} s",
                            total_vol=total_vol, duration=dur, reason=reason, transaction_id=tx_id
                        )
                    self.log(f"FINISHED de una transacción anterior (transaction_id={tx_id}) registrado sin alterar "
                             f"el riego en curso ({active_tx})", ws_id=ws_id)
                    self._ack_finished(ws_id, tx_id)
                    return

                # 2. Actualizar estado en memoria tras persistir con éxito
                st["pending_start"] = False
                st["pending_since"] = None
                st.pop("interrupted_watering", None)
                st["transaction_id"] = None
                if reason == "LEAK":
                    st["last_leak_summary"] = {
                        "op": op_id or "MANUAL",
                        "vol": total_vol,
                        "dur": dur,
                        "transaction_id": tx_id,
                    }

                st["operator"] = None
                st["flow"] = 0.0
                if reason == "LEAK":
                    self._mark_leak_cut_weather_block(ws_id, st)
                pending_weather_stop = bool(st.pop("pending_weather_stop", False)) or (ws_id in self.weather_alerts)
                if st["status"] == STATUS_WATERING:
                    if reason == "LEAK":
                        self.set_station_status(ws_id, STATUS_LEAK)
                    elif reason == "MONITOR_DOWN":
                        self.set_station_status(ws_id, STATUS_OFFLINE)
                    elif reason in ("CENTRAL_BLOCK", "WEATHER_ALERT") or pending_weather_stop:
                        self.set_station_status(ws_id, STATUS_OUT_OF_SERVICE)
                    else:
                        self.set_station_status(ws_id, STATUS_AVAILABLE)

                # 3. Notificar al operario únicamente si la transacción no estaba ya registrada
                if inserted:
                    summary_msg = f"Riego FINALIZADO ({reason}): {total_vol:.2f} L consumidos en {dur} s"
                    if self._weather_cancelled_tx.pop(tx_id, None):
                        summary_msg = (f"Riego CANCELADO por alerta climática antes de su confirmación: la válvula "
                                       f"llegó a abrirse ({total_vol:.2f} L en {dur} s)")
                    self.notify_operator(
                        op_id, "SUMMARY", ws_id, summary_msg,
                        total_vol=total_vol, duration=dur, reason=reason,
                        transaction_id=tx_id
                    )
                else:
                    self.log(f"Evento FINISHED duplicado ignorado (transaction_id={tx_id})", ws_id=ws_id)

                # 4. Confirmar al Engine el registro (también de duplicados) para que deje de conservarlo
                if engine_tx:
                    self._ack_finished(ws_id, tx_id)

    # --------------------------------------------------------------------------
    # CONSUMIDORES Y PUBLICADORES KAFKA
    # --------------------------------------------------------------------------
    def run_kafka_requests_consumer(self):
        while self.running:
            try:
                consumer = make_consumer(
                    self.kafka_bootstrap,
                    [TOPIC_REQUESTS],
                    group_prefix="central-requests",
                    group_id="central-requests",
                    auto_offset_reset="latest"
                )
                for msg in consumer:
                    if not self.running:
                        break
                    data = msg.value
                    if not isinstance(data, dict):
                        continue
                    op = str(data.get("op", "")).strip().upper()
                    ws_id = str(data.get("ws", "")).strip().upper()
                    try:
                        duration = int(data.get("duration", 10))
                    except (ValueError, TypeError):
                        duration = 10
                    # Kafka no informa de la IP del productor: se registra la que declara el FO
                    try:
                        fo_ip = str(ipaddress.ip_address(str(data.get("source_ip", "")).strip()))
                        note = "IP declarada por el FO (no verificada por Kafka)"
                    except ValueError:
                        fo_ip, note = "DESCONOCIDO", "El FO no declaró una IP válida"
                    if op and ws_id:
                        self.request_watering(op, ws_id, duration, source_ip=fo_ip, origin_note=note)
            except Exception as exc:
                if self.running:
                    self.log(f"Aviso en consumidor Kafka fo_requests ({exc}). Reintentando...")
                    time.sleep(2.0)

    def run_kafka_events_consumer(self):
        while self.running:
            try:
                consumer = make_consumer(
                    self.kafka_bootstrap,
                    [TOPIC_EVENTS],
                    group_prefix="central-events",
                    group_id="central-events",
                    auto_offset_reset="earliest",
                    enable_auto_commit=False
                )
                for msg in consumer:
                    if not self.running:
                        break
                    if msg.value is not None:
                        self._process_kafka_event(msg.value)
                    if hasattr(consumer, "commit"):
                        consumer.commit()
            except Exception as exc:
                if self.running:
                    self.log(f"Aviso en consumidor Kafka ws_events ({exc}). Reintentando...")
                    time.sleep(2.0)

    def _status_snapshot(self) -> List[Dict[str, Any]]:
        """Snapshot del estado de todas las WS que se publica en Kafka (TOPIC_STATUS)."""
        with self.lock:
            return [
                {
                    "id": s["id"],
                    "location": s["location"],
                    "status": s["status"],
                    "flow": s["flow"],
                    "vol": s["vol"],
                    "operator": s["operator"],
                    # Incidencia del canal cifrado y disponibilidad efectiva para nuevos riegos
                    # (los FO los muestran en 'l'; campos nuevos: un FO anterior los ignora)
                    "channel_error": self.channel_error(s["id"]),
                    "available_for_watering": self.accepts_new_waterings(s),
                }
                for s in self.stations.values()
            ]

    def run_kafka_status_publisher(self):
        """Publica periódicamente el snapshot del estado de todas las estaciones en Kafka (TOPIC_STATUS)."""
        while self.running:
            send_kafka(self.producer, TOPIC_STATUS, self._status_snapshot())
            time.sleep(2.0)

    # --------------------------------------------------------------------------
    # ÓRDENES ARBITRARIAS DE CENTRAL
    # --------------------------------------------------------------------------
    def _target_stations(self, target: str) -> List[str]:
        target = target.strip().upper()
        if target == "ALL":
            return list(self.stations.keys())
        return [target] if target in self.stations else []

    def block_station(self, target: str, source_ip: str = "CENTRAL", origin_note: str = ""):
        """Pone una o todas las WS fuera de servicio (estado NARANJA)."""
        stations = self._target_stations(target)
        if not stations:
            self.log(f"No se encontró la estación '{target}' para bloquear.")
            return

        for ws_id in stations:
            with self.lock:
                st = self.stations[ws_id]
                if st["status"] == STATUS_OFFLINE:
                    self.log(f"No se puede bloquear {ws_id}: está desconectada.", ws_id=ws_id)
                    continue
                if st["status"] == STATUS_WATERING:
                    self.notify_operator(st["operator"], "STEP", ws_id,
                                         "Estación bloqueada por CENTRAL: Riego detenido")
                st["pending_start"] = False
                st["pending_since"] = None
                # Bloqueo manual: solo lo levanta una activación explícita (no la cancelación del clima)
                st["central_block"] = True
                if st.get("keys_revoked"):
                    self._save_security_state(ws_id)  # se conserva tras reiniciar y re-autenticarse
                self.set_station_status(ws_id, STATUS_OUT_OF_SERVICE)
                self.send_ws_command(ws_id, "BLOCK")
                self.log("Puesta en FUERA DE SERVICIO por orden de CENTRAL", ws_id=ws_id)
                self.audit_event(ws_id, source_ip, "STATION_BLOCKED",
                                 f"Estación {ws_id} bloqueada (FUERA DE SERVICIO) por orden de CENTRAL", origin_note)

    def activate_station(self, target: str, source_ip: str = "CENTRAL", origin_note: str = ""):
        """Reactiva una o todas las WS desde Fuera de Servicio comprobando que Monitor y Engine estén operativos."""
        stations = self._target_stations(target)
        if not stations:
            self.log(f"No se encontró la estación '{target}' para activar.")
            return

        for ws_id in stations:
            with self.lock:
                st = self.stations[ws_id]
                if st.get("keys_revoked"):
                    self.log(f"No se puede activar {ws_id}: claves revocadas, el Monitor debe re-autenticarse", ws_id=ws_id)
                    continue
                monitor_connected = (ws_id in self.station_sockets) and (st["status"] != STATUS_OFFLINE)
                engine_ok = bool(st.get("engine_ok", False))
                reason = st.get("engine_reason") or "Engine no conectado al Monitor"

                if not monitor_connected:
                    if st["status"] != STATUS_OFFLINE:
                        self.set_station_status(ws_id, STATUS_OFFLINE)
                    self.log(f"No se puede activar {ws_id}: no hay conexión física con el monitor", ws_id=ws_id)
                    continue

                if st["status"] == STATUS_OUT_OF_SERVICE:
                    st["central_block"] = False
                    self.send_ws_command(ws_id, "ACTIVATE")
                    if engine_ok:
                        self.set_station_status(ws_id, STATUS_AVAILABLE)
                        self.log("Activada y en servicio (DISPONIBLE): Monitor y Engine operativos", ws_id=ws_id)
                    else:
                        self.set_station_status(ws_id, STATUS_LEAK)
                        self.log(f"No puede pasar a DISPONIBLE: pasa a FUGA ({reason})", ws_id=ws_id)
                    self.audit_event(ws_id, source_ip, "STATION_ACTIVATED",
                                     f"Estación {ws_id} activada por orden de CENTRAL (queda {st['status']})", origin_note)
                elif st["status"] == STATUS_LEAK:
                    if engine_ok:
                        self.send_ws_command(ws_id, "ACTIVATE")
                        self.set_station_status(ws_id, STATUS_AVAILABLE)
                        self.log("Activada y en servicio (DISPONIBLE): Monitor y Engine operativos", ws_id=ws_id)
                        self.audit_event(ws_id, source_ip, "STATION_ACTIVATED",
                                         f"Estación {ws_id} activada por orden de CENTRAL (queda DISPONIBLE)", origin_note)
                    else:
                        self.log(f"No se puede activar {ws_id} a DISPONIBLE: se mantiene en FUGA ({reason})", ws_id=ws_id)
                elif st["status"] == STATUS_AVAILABLE and not engine_ok:
                    self.set_station_status(ws_id, STATUS_LEAK)
                    self.log(f"No puede mantenerse DISPONIBLE: pasa a FUGA ({reason})", ws_id=ws_id)

    @staticmethod
    def _is_authorized_admin_request(client_ip: str, headers=None) -> bool:
        """Verifica que la petición administrativa provenga directamente de loopback (127.0.0.1 / ::1)
        o presente un token administrativo válido (WM_ADMIN_TOKEN). Una petición reenviada por un
        proxy (p. ej. el Front, que añade X-Forwarded-For) no se considera local aunque llegue de
        127.0.0.1: así un usuario anónimo del Front nunca hereda la exención local."""
        ip = (client_ip or "").strip()
        proxied = headers is not None and bool(headers.get("X-Forwarded-For"))
        if ip in ("127.0.0.1", "::1", "::ffff:127.0.0.1") and not proxied:
            return True
        expected_token = (os.getenv("WM_ADMIN_TOKEN") or "").strip()
        if expected_token and headers is not None:
            provided_token = (headers.get("X-Admin-Token") or "").strip()
            if provided_token and hmac.compare_digest(provided_token, expected_token):
                return True
        return False

    def register_station(self, ws_id: str, location: str = "Parque Municipal", source_ip: str = "CENTRAL",
                         origin_note: str = "") -> bool:
        """Da de alta dinámicamente una nueva estación autorizada en memoria y en SQLite.
        Valida el formato WS- seguido de al menos dos dígitos (ej. WS-07, WS-100).
        Si la estación ya existe, registra un aviso y devuelve False sin modificar su ubicación, estado ni conexiones."""
        clean_id = (ws_id or "").strip().upper()
        clean_loc = (location or "Parque Municipal").strip() or "Parque Municipal"
        if not STATION_ID_RE.fullmatch(clean_id):
            self.log(
                f"Aviso: identificador de estación no válido ('{ws_id}'). "
                f"Debe tener formato WS- seguido de al menos dos dígitos (ej. WS-07)."
            )
            return False

        with self.lock:
            if clean_id in self.stations:
                self.log(
                    f"Aviso: la estación {clean_id} ya existe; no se modifica su ubicación, estado ni conexiones.",
                    ws_id=clean_id
                )
                return False

            self.stations[clean_id] = {
                "id": clean_id,
                "location": clean_loc,
                "status": STATUS_OFFLINE,
                "flow": 0.0,
                "vol": 0.0,
                "operator": None,
                "start_time": None,
                "transaction_id": None,
                "pending_start": False,
                "pending_since": None,
                "engine_ok": False,
                "engine_reason": "Engine no conectado al Monitor",
                "last_active": time.time(),
            }
            self._update_station_db(clean_id, location=clean_loc, status=STATUS_OFFLINE)
            self.log(f"Nueva estación dada de alta en CENTRAL: {clean_id} ({clean_loc})", ws_id=clean_id)
            self.audit_event(clean_id, source_ip, "STATION_REGISTERED",
                             f"Nueva estación {clean_id} dada de alta en CENTRAL", f"Ubicación: {clean_loc}"
                             + (f" | {origin_note}" if origin_note else ""))
            return True

    # --------------------------------------------------------------------------
    # PANEL DE MONITORIZACIÓN EN CONSOLA (CÓDIGOS DE COLOR ANSI)
    # --------------------------------------------------------------------------
    def print_panel(self):
        with self.lock:
            print("\n" + "=" * 95)
            print(f" {COLOR_BOLD}WM_CENTRAL — PANEL DE MONITORIZACIÓN Y CONTROL EN TIEMPO REAL{COLOR_RESET}")
            print("=" * 95)
            header = f"{'ID':<9}{'UBICACIÓN':<22}{'ESTADO':<22}{'CAUDAL(L/min)':>14}{'VOL.ACUM(L)':>14}  {'OPERARIO'}"
            print(f"{COLOR_BOLD}{header}{COLOR_RESET}")
            print("-" * 95)

            total_available = 0
            total_watering = 0
            total_leak = 0
            total_blocked = 0
            total_offline = 0

            for ws_id, st in sorted(self.stations.items()):
                stat = st["status"]
                if stat == STATUS_AVAILABLE: total_available += 1
                elif stat == STATUS_WATERING: total_watering += 1
                elif stat == STATUS_LEAK: total_leak += 1
                elif stat == STATUS_OUT_OF_SERVICE: total_blocked += 1
                elif stat == STATUS_OFFLINE: total_offline += 1

                # Formateo de estado con su color exacto (amarillo si el canal cifrado falla)
                view = dict(st, id=ws_id, channel_error=self.channel_error(ws_id))
                status_colored = format_station_status(view)
                # Si está regando, mostrar caudal y volumen parpadeando
                flow_str = f"{st['flow']:>14.1f}"
                vol_str = f"{st['vol']:>14.1f}"
                op_str = st['operator'] or "—"

                print(f"{ws_id:<9}{st['location'][:20]:<22}{status_colored:<31}{flow_str}{vol_str}  {op_str}")
                incident = station_incident_text(view)
                if incident:
                    print(f"  \033[91;1m└─ [INCIDENCIA] {incident}\033[0m")

            print("-" * 95)
            print(f" Resumen: {total_available} Disponibles | {total_watering} Regando | "
                  f"{total_leak} Fugas | {total_blocked} Fuera de Servicio | {total_offline} Desconectadas")
            print("=" * 95 + "\n")

    # --------------------------------------------------------------------------
    # API_CENTRAL (REST) E INTERFAZ WEB: vistas, autenticación y validación
    # --------------------------------------------------------------------------
    OPERATOR_ID_RE = re.compile(r"^[A-Z0-9_-]{1,32}$")

    def _station_view(self, s: Dict[str, Any]) -> Dict[str, Any]:
        """Representación pública de una WS (sin claves ni huellas de credenciales)."""
        return {
            "id": s["id"],
            "location": s["location"],
            "status": s["status"],
            "flow": s.get("flow", 0.0),
            "vol": s.get("vol", 0.0),
            "operator": s.get("operator"),
            "transaction_id": s.get("transaction_id"),
            "pending_start": bool(s.get("pending_start")),
            "start_time": s.get("start_time"),
            "engine_ok": bool(s.get("engine_ok")),
            "engine_reason": s.get("engine_reason"),
            "monitor_connected": s["id"] in self.station_sockets,
            "has_key": s["id"] in self.station_keys,
            "keys_revoked": bool(s.get("keys_revoked")),
            "central_block": bool(s.get("central_block")),
            # Estado del canal cifrado, separado del estado operativo ("status")
            "channel_error": self.channel_error(s["id"]),
            "available_for_watering": self.accepts_new_waterings(s),
            "weather_alert": self.weather_alerts.get(s["id"]),
            "weather_info": self.weather_status.get(s["id"]),
            **self._registry_fields(s["id"]),
        }

    def _waterings_view(self) -> List[Dict[str, Any]]:
        """Riegos en curso: estaciones regando o con la orden de inicio pendiente de confirmar."""
        return [
            {
                "ws_id": s["id"],
                "operator": s.get("operator"),
                "transaction_id": s.get("transaction_id"),
                "state": "REGANDO" if s["status"] == STATUS_WATERING else "PENDIENTE_CONFIRMACION",
                "start_time": s.get("start_time"),
                "flow": s.get("flow", 0.0),
                "vol": s.get("vol", 0.0),
            }
            for s in self.stations.values()
            if s["status"] == STATUS_WATERING or s.get("pending_start")
        ]

    def _operators_view(self) -> List[Dict[str, Any]]:
        """Operarios registrados con su estado actual (regando o en espera) y sus riegos en curso."""
        with self._get_db() as db:
            ops = [dict(r) for r in db.execute("SELECT id, name FROM operators ORDER BY id").fetchall()]
        waterings = self._waterings_view()
        known = {o["id"] for o in ops}
        for w in waterings:  # p. ej. riegos ordenados desde la consola de CENTRAL
            if w["operator"] and w["operator"] not in known:
                ops.append({"id": w["operator"], "name": w["operator"]})
                known.add(w["operator"])
        for o in ops:
            o["waterings"] = [w for w in waterings if w["operator"] == o["id"]]
            o["status"] = "REGANDO" if o["waterings"] else "EN_ESPERA"
        return ops

    WEATHER_AUTH_MAX_FAILS = 10

    def _weather_auth_blocked(self, ip: str) -> bool:
        now = time.time()
        with self.lock:
            fails = getattr(self, "_weather_auth_fails", None)
            if fails is None:
                fails = self._weather_auth_fails = {}
            recent = [t for t in fails.get(ip, []) if now - t < 60]
            if recent:
                fails[ip] = recent
            else:
                fails.pop(ip, None)
            return len(recent) >= self.WEATHER_AUTH_MAX_FAILS

    def _weather_auth_failed(self, ip: str):
        with self.lock:
            fails = getattr(self, "_weather_auth_fails", None)
            if fails is None:
                fails = self._weather_auth_fails = {}
            if ip not in fails and len(fails) >= 1000:
                fails.pop(next(iter(fails)))
            fails.setdefault(ip, []).append(time.time())

    @staticmethod
    def _check_weather_token(headers) -> tuple:
        """Las notificaciones de WM_W exigen el secreto compartido WM_WEATHER_TOKEN.
        Sin configurar en Central, se rechazan siempre (nunca acceso anónimo).
        Devuelve (0, "") si es válido o (código HTTP, mensaje)."""
        expected = (os.getenv("WM_WEATHER_TOKEN") or "").strip()
        if not expected:
            return 503, "Notificaciones climáticas deshabilitadas: WM_WEATHER_TOKEN no configurado en Central"
        provided = (headers.get("X-Weather-Token") or "").strip() if headers is not None else ""
        if not provided or not hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8")):
            return 401, "Token de WM_W ausente o no válido"
        return 0, ""

    @staticmethod
    def _parse_weather_body(data: Dict[str, Any]) -> tuple:
        """Valida los datos climáticos de WM_W. Devuelve (valores, "") o (None, error)."""
        try:
            temp = data.get("temp", 0.0)
            if isinstance(temp, bool) or not isinstance(temp, (int, float)) or temp != temp or abs(temp) > 100:
                return None, "'temp' debe ser un número entre -100 y 100"
            alert = data.get("alert", False)
            if not isinstance(alert, bool):
                return None, "'alert' debe ser true o false"
            values = {"temp": float(temp), "alert_active": alert}
            for field, key, default, maxlen in (("city", "city", "", 80), ("condition", "cond", "Clear", 40),
                                                ("reason", "reason", "Condición meteorológica adversa", 200)):
                val = data.get(field, default)
                if not isinstance(val, str) or len(val) > maxlen:
                    return None, f"'{field}' debe ser un texto de como máximo {maxlen} caracteres"
                values[key] = val.strip() or default
            return values, ""
        except Exception:
            return None, "Datos climáticos no válidos"

    # --------------------------------------------------------------------------
    # CONTROL DE API_CENTRAL (parada / recuperación independientes del núcleo)
    # --------------------------------------------------------------------------
    API_SUPERVISOR_INTERVAL = 2.0

    def _run_web_server_guarded(self):
        """Ejecuta el servidor HTTP. Si termina por una excepción (caída inesperada) lo deja anotado
        para que el supervisor lo relance; si termina por 'api off' no se relanza."""
        try:
            self.run_web_server()
        except Exception as exc:
            with self._api_lock:
                first = not self._api_crashed   # solo se informa la primera caída de cada episodio
                self._api_crashed = True
            if first:
                self.log(f"API_Central CAÍDA de forma inesperada ({type(exc).__name__}: {exc}). "
                         f"El núcleo de Central y los riegos continúan; se intentará relanzar.")
                self.audit_event("API_CENTRAL", "CENTRAL", "API_ERROR",
                                 "API_Central caída de forma inesperada; el servicio de riego continúa.",
                                 f"{type(exc).__name__}: {exc}"[:200])
        finally:
            with self._api_lock:
                srv, self._web_server = self._web_server, None
            if srv is not None:
                try:
                    srv.server_close()
                except Exception:
                    pass

    def _start_web_thread_locked(self):
        self._web_thread = threading.Thread(target=self._run_web_server_guarded, daemon=True,
                                            name="API_Central")
        self._web_thread.start()

    def run_api_supervisor(self):
        """Mantiene API_Central en marcha: la relanza tras una caída inesperada, nunca tras 'api off'."""
        with self._api_lock:
            self._start_web_thread_locked()
        failed_checks = 0
        while self.running:
            time.sleep(self.API_SUPERVISOR_INTERVAL)
            # Un servidor cuyo hilo sigue vivo pero que ya no acepta conexiones (p. ej. fallo del
            # socket de escucha) también está caído: tras dos comprobaciones fallidas se detiene para
            # relanzarlo
            with self._api_lock:
                srv = self._web_server if not self._api_stopped_by_admin else None
            if srv is not None and not self._api_accepts_connections():
                failed_checks += 1
                if failed_checks >= 2:
                    failed_checks = 0
                    self._handle_unresponsive_api(srv)
            else:
                failed_checks = 0
            relaunch = False
            with self._api_lock:
                alive = self._web_thread is not None and self._web_thread.is_alive()
                if not alive and not self._api_stopped_by_admin:
                    relaunch = True
                    self._start_web_thread_locked()
            if relaunch and self._wait_api_listening(5.0):
                with self._api_lock:
                    was_crash, self._api_crashed = self._api_crashed, False
                if was_crash:
                    self.log("API_Central RESTAURADA tras la caída: el Front y WM_W pueden reconectar.")
                    self.audit_event("API_CENTRAL", "CENTRAL", "API_RESTORED",
                                     "API_Central restaurada automáticamente tras una caída inesperada.")

    def _api_accepts_connections(self) -> bool:
        try:
            with socket.create_connection(("127.0.0.1", self.web_port), timeout=1.0):
                return True
        except OSError:
            return False

    def _handle_unresponsive_api(self, srv):
        """API_Central sin respuesta aunque su hilo siga vivo: se trata como una caída inesperada."""
        with self._api_lock:
            if self._web_server is not srv or self._api_stopped_by_admin:
                return
            first = not self._api_crashed
            self._api_crashed = True
            thread = self._web_thread
        if first:
            self.log("API_Central CAÍDA de forma inesperada (no acepta conexiones). El núcleo de Central "
                     "y los riegos continúan; se relanza.")
            self.audit_event("API_CENTRAL", "CENTRAL", "API_ERROR",
                             "API_Central caída de forma inesperada; el servicio de riego continúa.",
                             "El servidor HTTP no acepta conexiones")
        try:
            srv.shutdown()
        except Exception:
            pass
        if thread is not None:
            thread.join(timeout=5.0)

    def _wait_api_listening(self, timeout: float) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self._api_lock:
                if self._web_server is not None:
                    return True
            time.sleep(0.05)
        return False

    def api_status(self) -> str:
        with self._api_lock:
            if self._web_server is not None:
                return "EN MARCHA"
            return "DETENIDA (api off)" if self._api_stopped_by_admin else "NO DISPONIBLE (relanzando)"

    def api_stop(self, source_ip: str = "CENTRAL") -> bool:
        """Parada voluntaria de API_Central: libera el puerto y no se relanza hasta 'api on'."""
        with self._api_lock:
            self._api_stopped_by_admin = True
            srv, thread = self._web_server, self._web_thread
        if srv is None:
            self.log("API_Central ya estaba detenida.")
            return False
        srv.shutdown()   # termina serve_forever; el hilo cierra el socket en su 'finally'
        if thread is not None:
            thread.join(timeout=5.0)
        self.log("API_Central DETENIDA por el administrador (api off). El servicio de riego continúa; "
                 "el Front y WM_W no podrán contactar con Central hasta 'api on'.")
        self.audit_event("API_CENTRAL", source_ip, "API_STOPPED",
                         "API_Central detenida por el administrador (parada controlada).")
        return True

    def api_start(self, source_ip: str = "CENTRAL") -> bool:
        """Recupera API_Central tras 'api off' sin reiniciar Central."""
        with self._api_lock:
            if self._web_server is not None:
                self.log("API_Central ya está en marcha.")
                return False
            self._api_stopped_by_admin = False
            self._api_crashed = False
            if self._web_thread is None or not self._web_thread.is_alive():
                self._start_web_thread_locked()
        if not self._wait_api_listening(5.0):
            self.log("API_Central no se pudo iniciar todavía; el supervisor lo seguirá intentando.")
            return False
        self.log(f"API_Central RESTAURADA (api on) en el puerto {self.web_port}.")
        self.audit_event("API_CENTRAL", source_ip, "API_RESTORED",
                         "API_Central restaurada por el administrador (api on).")
        return True

    def run_web_server(self):
        central_self = self

        class DashboardHandler(http.server.BaseHTTPRequestHandler):
            MAX_BODY = 64 * 1024

            def log_message(self, format, *args):
                return  # Silenciar logs HTTP en consola

            # ---------------- utilidades ----------------
            def _send_json(self, code: int, obj, extra_headers: Optional[Dict[str, str]] = None):
                body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Access-Control-Allow-Origin", "*")
                if extra_headers:
                    for hk, hv in extra_headers.items():
                        self.send_header(hk, str(hv))
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _path(self) -> List[str]:
                path = self.path.split("?", 1)[0].rstrip("/") or "/"
                return [p for p in path.split("/") if p]

            def _client_ip(self) -> str:
                return self.client_address[0] if self.client_address else "desconocida"

            def _origin(self) -> tuple:
                """(IP de origen, nota) para la auditoría. La IP es la del socket, que no se puede
                falsificar. X-Forwarded-For solo se acepta como IP del cliente si la petición llega de
                un proxy de confianza ($WM_TRUSTED_PROXIES, p. ej. la IP del Front); si no, el valor
                declarado se anota como no confiable."""
                peer = self._client_ip()
                xff = (self.headers.get("X-Forwarded-For") or "").strip()
                if not xff:
                    return peer, ""
                try:
                    declared = str(ipaddress.ip_address(xff.split(",")[-1].strip()))
                except ValueError:
                    declared = None
                trusted = {p.strip() for p in os.getenv("WM_TRUSTED_PROXIES", "").split(",") if p.strip()}
                if declared and peer in trusted:
                    return declared, f"Cliente web vía proxy de confianza {peer}"
                return peer, f"X-Forwarded-For no confiable: {declared or 'valor no válido'}"

            def _read_json(self):
                """Cuerpo JSON (objeto). Devuelve (datos, None) o (None, error)."""
                try:
                    length = int(self.headers.get("Content-Length", 0) or 0)
                except ValueError:
                    return None, "Content-Length no válido"
                if length < 0 or length > self.MAX_BODY:
                    return None, "Cuerpo de la petición demasiado grande"
                raw = self.rfile.read(length).decode("utf-8", errors="replace") if length else ""
                if not raw.strip():
                    return {}, None
                try:
                    data = json.loads(raw)
                except ValueError:
                    return None, "El cuerpo no es JSON válido"
                if not isinstance(data, dict):
                    return None, "El cuerpo debe ser un objeto JSON"
                return data, None

            def _audit_api_error(self, method: str, exc: Exception):
                path = self.path.split("?")[0]
                central_self.log(f"Error interno en API_Central ({method} {path}): {exc.__class__.__name__}")
                ip, note = self._origin()
                central_self._audit_throttled(
                    "API_CENTRAL", ip, "API_ERROR", f"{method} {path} {exc.__class__.__name__}",
                    f"Error interno de API_Central en {method} {path} ({exc.__class__.__name__})"
                    + (f" | {note}" if note else ""))

            # ---------------- GET (consultas públicas) ----------------
            def do_GET(self):
                try:
                    parts = self._path()
                    if parts == [] or (parts and parts[0].startswith("index")):
                        body = central_self._get_dashboard_html().encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "text/html; charset=utf-8")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    if len(parts) < 2 or parts[0] != "api":
                        return self._send_json(404, {"status": "not_found", "msg": "Recurso no encontrado"})
                    if parts == ["api", "weather", "auth"]:
                        return self._weather_auth_check()
                    res = parts[1]
                    with central_self.lock:
                        if res == "status" and len(parts) == 2:
                            st_list = []
                            for s in central_self.stations.values():
                                item = dict(s)
                                item["has_key"] = (s["id"] in central_self.station_keys)
                                item["keys_revoked"] = bool(s.get("keys_revoked"))
                                item["channel_error"] = central_self.channel_error(s["id"])
                                item["available_for_watering"] = central_self.accepts_new_waterings(s)
                                item["weather_alert"] = central_self.weather_alerts.get(s["id"])
                                item["weather_info"] = central_self.weather_status.get(s["id"])
                                item.update(central_self._registry_fields(s["id"]))
                                st_list.append(item)
                            return self._send_json(200, {
                                "stations": st_list,
                                "weather_alerts": central_self.weather_alerts,
                                "weather_status": central_self.weather_status,
                                "weather_errors": central_self.weather_service_errors,
                                "weather_feed": central_self.weather_feed_view(),
                                "logs": central_self.recent_logs[-25:],
                                "audits": central_self.recent_audits[-25:],
                                "timestamp": datetime.now().strftime("%H:%M:%S")
                            })
                        if res == "stations" and len(parts) == 2:
                            return self._send_json(200, [central_self._station_view(s)
                                                         for s in central_self.stations.values()])
                        if res == "stations" and len(parts) == 3:
                            st = central_self.stations.get(parts[2].upper())
                            if not st:
                                return self._send_json(404, {"status": "not_found",
                                                             "msg": f"La estación '{parts[2]}' no existe"})
                            return self._send_json(200, central_self._station_view(st))
                        if res == "waterings" and len(parts) == 2:
                            return self._send_json(200, central_self._waterings_view())
                        if res == "operators" and len(parts) in (2, 3):
                            ops = central_self._operators_view()
                            if len(parts) == 2:
                                return self._send_json(200, ops)
                            op = next((o for o in ops if o["id"] == parts[2].upper()), None)
                            if not op:
                                return self._send_json(404, {"status": "not_found",
                                                             "msg": f"El operario '{parts[2]}' no existe"})
                            return self._send_json(200, op)
                        if res == "audit" and len(parts) == 2:
                            return self._send_json(200, list(central_self.recent_audits))
                        if res == "weather" and len(parts) == 2:
                            return self._send_json(200, {
                                "weather_status": dict(central_self.weather_status),
                                "weather_alerts": dict(central_self.weather_alerts),
                                "weather_errors": dict(central_self.weather_service_errors),
                                "weather_feed": central_self.weather_feed_view(),
                                **central_self.weather_status
                            })
                        if res == "history" and len(parts) == 2:
                            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                            paginated = ("page" in qs) or (qs.get("paginated", ["0"])[0] in ("1", "true", "yes"))

                            def _parse_int(name: str, default: Optional[int]) -> Optional[int]:
                                raw = (qs.get(name) or [None])[0]
                                if raw is None or str(raw).strip() == "":
                                    return default
                                try:
                                    return int(raw)
                                except ValueError:
                                    return default

                            with central_self._get_db() as db:
                                total = int(db.execute("SELECT COUNT(*) FROM watering_history").fetchone()[0])
                                if paginated:
                                    raw_ps = (qs.get("page_size") or qs.get("limit") or ["25"])[0]
                                    if str(raw_ps).strip().lower() == "all":
                                        page_size = max(1, total)
                                        page = 1
                                        total_pages = 1
                                        rows = db.execute("""
                                            SELECT id, ws_id, operator_id, start_time, end_time, total_vol, duration_sec, reason
                                            FROM watering_history ORDER BY id DESC
                                        """).fetchall()
                                    else:
                                        page_size = _parse_int("page_size", None)
                                        if page_size is None:
                                            page_size = _parse_int("limit", 25) or 25
                                        page_size = max(1, min(page_size, 500))
                                        total_pages = max(1, (total + page_size - 1) // page_size)
                                        page = max(1, min(_parse_int("page", 1) or 1, total_pages))
                                        offset = (page - 1) * page_size
                                        rows = db.execute("""
                                            SELECT id, ws_id, operator_id, start_time, end_time, total_vol, duration_sec, reason
                                            FROM watering_history ORDER BY id DESC LIMIT ? OFFSET ?
                                        """, (page_size, offset)).fetchall()
                                    return self._send_json(200, {
                                        "items": [dict(r) for r in rows],
                                        "total": total,
                                        "page": page,
                                        "page_size": page_size,
                                        "total_pages": total_pages,
                                        "has_prev": page > 1,
                                        "has_next": page < total_pages,
                                    }, extra_headers={"X-Total-Count": str(total)})

                                # Formato lista (compatible con clientes existentes), sin recortar a 20 por defecto
                                lim = _parse_int("limit", None)
                                off = max(0, _parse_int("offset", 0) or 0)
                                if lim is not None and lim > 0:
                                    rows = db.execute("""
                                        SELECT id, ws_id, operator_id, start_time, end_time, total_vol, duration_sec, reason
                                        FROM watering_history ORDER BY id DESC LIMIT ? OFFSET ?
                                    """, (lim, off)).fetchall()
                                else:
                                    rows = db.execute("""
                                        SELECT id, ws_id, operator_id, start_time, end_time, total_vol, duration_sec, reason
                                        FROM watering_history ORDER BY id DESC
                                    """).fetchall()
                            return self._send_json(200, [dict(r) for r in rows],
                                                   extra_headers={"X-Total-Count": str(total)})
                    return self._send_json(404, {"status": "not_found", "msg": "Recurso no encontrado"})
                except Exception as exc:
                    self._audit_api_error("GET", exc)
                    return self._send_json(500, {"status": "error", "msg": "Error interno"})

            # ---------------- notificaciones de WM_W (protegidas) ----------------
            def _weather_request(self, method: str, parts: List[str]):
                code, msg = central_self._check_weather_token(self.headers)
                if code:
                    ip, note = self._origin()
                    if central_self._audit_throttled(
                            "WM_W", ip, "WEATHER_AUTH_DENIED", f"HTTP {code}",
                            f"Notificación climática RECHAZADA ({method} {self.path.split('?')[0]}): {msg}"
                            + (f" | {note}" if note else "")):
                        central_self.log(f"Notificación climática RECHAZADA desde {ip} ({msg})")
                    return self._send_json(code, {"status": "unauthorized" if code == 401 else "disabled",
                                                  "msg": msg})
                central_self.weather_feed_seen(self._client_ip())
                data, err = self._read_json()
                if err:
                    return self._send_json(400, {"status": "invalid", "msg": err})

                if method == "POST":            # Compatibilidad: POST /api/weather/alert con ws_id en el cuerpo
                    ws_id = str(data.get("ws_id") or "").strip().upper()
                else:
                    ws_id = parts[2].upper()
                    body_ws = str(data.get("ws_id") or ws_id).strip().upper()
                    if body_ws != ws_id:
                        return self._send_json(400, {"status": "invalid",
                                                     "msg": "'ws_id' del cuerpo no coincide con la ruta"})
                if not STATION_ID_RE.fullmatch(ws_id):
                    return self._send_json(400, {"status": "invalid", "msg": "Identificador de estación no válido"})
                if ws_id not in central_self.stations:
                    return self._send_json(404, {"status": "not_found", "msg": f"La estación '{ws_id}' no existe"})

                if method == "DELETE":          # Cancelación de la alerta climática
                    with central_self.lock:
                        current = dict(central_self.weather_alerts.get(ws_id) or {})
                    if not current:
                        return self._send_json(404, {"status": "not_found",
                                                     "msg": f"No hay alerta climática activa para {ws_id}"})
                    central_self.handle_weather_alert(
                        ws_id=ws_id, city=current.get("city", ""), temp=float(current.get("temp", 0.0)),
                        cond=current.get("condition", "Clear"), alert_active=False,
                        reason="Cancelación de la alerta notificada por WM_W", source_ip=self._client_ip())
                    return self._send_json(200, {"status": "ok", "ws_id": ws_id, "alert": False})

                values, err = central_self._parse_weather_body(data)
                if err:
                    return self._send_json(400, {"status": "invalid", "msg": err})
                central_self.handle_weather_alert(ws_id=ws_id, source_ip=self._client_ip(), **values)
                return self._send_json(200, {"status": "ok", "ws_id": ws_id, "alert": values["alert_active"]})

            # ---------------- acciones de control (protegidas) ----------------
            def _action_request(self):
                origin_ip, origin_note = self._origin()
                if not central_self._is_authorized_admin_request(self._client_ip(), self.headers):
                    if central_self._audit_throttled(
                            "API_CENTRAL", origin_ip, "API_AUTH_DENIED", "token",
                            "Acción de control DENEGADA: token de administración ausente o no válido"
                            + (f" | {origin_note}" if origin_note else "")):
                        central_self.log(f"Acción de control DENEGADA desde {origin_ip}: token de "
                                         f"administración ausente o no válido")
                    return self._send_json(403, {"status": "forbidden", "created": False,
                                                 "msg": "Acceso denegado: se requiere el token de administración "
                                                        "(o ejecutar la acción desde la máquina de Central)"})
                data, err = self._read_json()
                if err:
                    return self._send_json(400, {"status": "invalid", "msg": err})
                action = str(data.get("action") or "").strip().lower()
                ws_id = str(data.get("ws") or "").strip().upper()
                if action not in ("start", "block", "activate", "revoke_keys", "restore_keys", "register"):
                    return self._send_json(400, {"status": "invalid", "msg": f"Acción no válida: '{action}'"})
                if not ws_id:
                    return self._send_json(400, {"status": "invalid", "msg": "Falta la estación ('ws')"})

                if action == "register":
                    loc = str(data.get("location") or "Parque Municipal")
                    if not STATION_ID_RE.fullmatch(ws_id):
                        central_self.register_station(ws_id, loc, origin_ip, origin_note)
                        return self._send_json(400, {"status": "invalid", "created": False,
                                                     "msg": "Formato de ID no válido: use WS- seguido de al menos dos dígitos"})
                    created = central_self.register_station(ws_id, loc, origin_ip, origin_note)
                    return self._send_json(200, {"status": "ok", "created": True} if created else
                                           {"status": "exists", "created": False,
                                            "msg": f"La estación {ws_id} ya existe"})

                all_allowed = action in ("start", "block", "activate")
                if ws_id == "ALL" and not all_allowed:
                    return self._send_json(400, {"status": "invalid", "msg": "Esta acción requiere una estación concreta"})
                if ws_id != "ALL" and ws_id not in central_self.stations:
                    return self._send_json(404, {"status": "not_found", "msg": f"La estación '{ws_id}' no existe"})

                if action == "start":
                    duration = data.get("duration", 10)
                    op = str(data.get("op") or "CENTRAL").strip().upper()
                    if isinstance(duration, bool) or not isinstance(duration, int) or not 1 <= duration <= 86400:
                        return self._send_json(400, {"status": "invalid",
                                                     "msg": "'duration' debe ser un entero entre 1 y 86400 segundos"})
                    if not central_self.OPERATOR_ID_RE.fullmatch(op):
                        return self._send_json(400, {"status": "invalid", "msg": "Identificador de operario no válido"})
                    ok, msg = central_self.request_watering(op, ws_id, duration, origin_ip,
                                                            origin_note or "Solicitud por API_Central")
                    return self._send_json(200 if ok else 409, {"status": "ok" if ok else "denied", "msg": msg})

                if action in ("revoke_keys", "restore_keys"):
                    central_self.revoke_station_keys(ws_id, origin_ip, origin_note or "Solicitud por API_Central")
                    return self._send_json(200, {"status": "ok", "ws": ws_id,
                                                 "msg": "Claves revocadas: la estación queda FUERA DE SERVICIO"})

                note = origin_note or "Solicitud por API_Central"
                if action == "block":
                    central_self.block_station(ws_id, origin_ip, note)
                else:
                    central_self.activate_station(ws_id, origin_ip, note)
                if ws_id == "ALL":
                    return self._send_json(200, {"status": "ok", "ws": "ALL"})
                with central_self.lock:
                    st = central_self.stations[ws_id]
                    new_status = st["status"]
                    done = (new_status == STATUS_OUT_OF_SERVICE) if action == "block" else \
                        (new_status not in (STATUS_OUT_OF_SERVICE, STATUS_OFFLINE) and not st.get("keys_revoked"))
                return self._send_json(200 if done else 409, {
                    "status": "ok" if done else "denied", "ws": ws_id, "station_status": new_status,
                    "msg": "" if done else ("No se pudo bloquear la estación" if action == "block" else
                                            "No se pudo activar la estación (desconectada, revocada o no operativa)")})

            def _weather_auth_check(self):
                """GET /api/weather/auth (cabecera X-Weather-Token): comprueba el token de WM_W SIN efectos
                secundarios: no cuenta como información meteorológica recibida (weather_feed_seen), no cambia
                alertas, climas ni estados de las WS. Lo usa deploy/lab.sh antes de dar WM_W por operativo.
                Límite: WEATHER_AUTH_MAX_FAILS fallos por IP y minuto (429 después); fallos auditados."""
                ip, note = self._origin()
                if central_self._weather_auth_blocked(ip):
                    return self._send_json(429, {"status": "too_many_requests",
                                                 "msg": "Demasiadas comprobaciones fallidas: espere un minuto"})
                code, msg = central_self._check_weather_token(self.headers)
                if code:
                    if code == 401:
                        central_self._weather_auth_failed(ip)
                    central_self._audit_throttled(
                        "WM_W", ip, "WEATHER_AUTH_CHECK_FAILED", f"HTTP {code}",
                        f"Comprobación del token de WM_W FALLIDA: {msg}" + (f" | {note}" if note else ""))
                    return self._send_json(code, {"status": "unauthorized" if code == 401 else "disabled",
                                                  "valid": False, "msg": msg})
                return self._send_json(200, {"status": "ok", "valid": True,
                                             "msg": "Token de WM_W aceptado por Central"})

            def _weather_error_request(self):
                code, msg = central_self._check_weather_token(self.headers)
                if code:
                    return self._send_json(code, {"status": "unauthorized" if code == 401 else "disabled", "msg": msg})
                central_self.weather_feed_seen(self._client_ip())
                data, err = self._read_json()
                if err:
                    return self._send_json(400, {"status": "invalid", "msg": err})
                city = str(data.get("city") or "").strip()[:80]
                error_code = str(data.get("error") or "").strip()[:40]
                detail = str(data.get("detail") or "").strip()[:200]
                central_self.handle_weather_error(city=city, error_code=error_code, detail=detail,
                                                  source_ip=self._client_ip())
                return self._send_json(200, {"status": "ok"})

            def _dispatch(self, method: str):
                try:
                    parts = self._path()
                    if parts == ["api", "action"] and method == "POST":
                        return self._action_request()
                    if parts[:2] == ["api", "weather"]:
                        if parts == ["api", "weather", "error"] and method == "POST":
                            return self._weather_error_request()
                        if parts == ["api", "weather", "alert"] and method == "POST":
                            return self._weather_request("POST", parts)
                        if len(parts) == 3 and method == "PUT":
                            return self._weather_request("PUT", parts)
                        if len(parts) == 4 and parts[3] == "alert" and method == "DELETE":
                            return self._weather_request("DELETE", parts)
                    known = parts in (["api", "action"], ["api", "weather", "alert"], ["api", "weather", "error"]) or parts[:2] == ["api", "weather"]
                    return self._send_json(405 if known else 404, {
                        "status": "method_not_allowed" if known else "not_found",
                        "msg": "Método no permitido para este recurso" if known else "Recurso no encontrado"})
                except Exception as exc:
                    self._audit_api_error(method, exc)
                    return self._send_json(500, {"status": "error", "msg": "Error interno"})

            def do_POST(self):
                self._dispatch("POST")

            def do_PUT(self):
                self._dispatch("PUT")

            def do_DELETE(self):
                self._dispatch("DELETE")

        server = http.server.ThreadingHTTPServer(("0.0.0.0", self.web_port), DashboardHandler)
        with self._api_lock:
            self._web_server = server
        self.log(f"Panel Web interactivo disponible en http://0.0.0.0:{self.web_port}/")
        server.serve_forever()

    def _get_dashboard_html(self) -> str:
        html_path = os.path.join(os.path.dirname(__file__), "dashboard.html")
        if os.path.isfile(html_path):
            with open(html_path, "r", encoding="utf-8") as f:
                return f.read()
        return "<h1>Error: dashboard.html no encontrado</h1>"


    # --------------------------------------------------------------------------
    # BUCLE PRINCIPAL Y MENÚ INTERACTIVO EN CONSOLA
    # --------------------------------------------------------------------------
    def run_cli_menu(self):
        help_text = (
            f"\n{COLOR_BOLD}COMANDOS DE CENTRAL:{COLOR_RESET}\n"
            f"  {COLOR_BOLD}p{COLOR_RESET}               -> Mostrar Panel de Monitorización con colores\n"
            f"  {COLOR_BOLD}s <WS> [seg]{COLOR_RESET}    -> Iniciar orden de riego (ej: s WS-01 15)\n"
            f"  {COLOR_BOLD}b <WS|ALL>{COLOR_RESET}      -> Bloquear estación (Fuera de Servicio)\n"
            f"  {COLOR_BOLD}a <WS|ALL>{COLOR_RESET}      -> Activar estación (vuelve a DISPONIBLE)\n"
            f"  {COLOR_BOLD}r <WS> [ubic]{COLOR_RESET}   -> Dar de alta nueva estación (ej: r WS-07 Central Park)\n"
            f"  {COLOR_BOLD}h{COLOR_RESET}               -> Ver histórico de riegos en BD\n"
            f"  {COLOR_BOLD}k <WS>{COLOR_RESET}          -> Restaurar / revocar claves simétricas de una WS\n"
            f"  {COLOR_BOLD}aud{COLOR_RESET}             -> Ver registro de auditoría estructurado\n"
            f"  {COLOR_BOLD}w{COLOR_RESET}               -> Ver alertas meteorológicas (WM_W)\n"
            f"  {COLOR_BOLD}api [on|off]{COLOR_RESET}    -> Estado / detener / recuperar API_Central (sin parar Central)\n"
            f"  {COLOR_BOLD}q{COLOR_RESET}               -> Detener WM_Central (pide confirmación)\n"
            f"  Desconectarse de la consola sin detener Central: Ctrl-P Ctrl-Q\n"
        )
        print(help_text)

        eof_times: List[float] = []
        while self.running:
            try:
                line = input("WM_Central> ").strip()
            except EOFError:
                # Fin de entrada: p. ej. se cerró el cliente de 'docker attach'. Central NO se detiene.
                # En una terminal la siguiente lectura espera a una nueva conexión; si los EOF se
                # repiten sin pausa (entrada cerrada definitivamente) se deja de leer la consola.
                now = time.time()
                eof_times = [t for t in eof_times if now - t < self.CONSOLE_EOF_WINDOW] + [now]
                if len(eof_times) >= self.CONSOLE_EOF_LIMIT:
                    self.log("Entrada de la consola cerrada: WM_Central continúa en marcha sin menú interactivo.")
                    self._keep_alive_without_console()
                    return
                self.log("Consola desconectada (fin de entrada). WM_Central sigue en marcha; vuelva a "
                         "conectarse con 'docker attach wm_central' y desconéctese con Ctrl-P Ctrl-Q.")
                time.sleep(1.0)
                continue
            except KeyboardInterrupt:
                print("\nCtrl-C ignorado: WM_Central sigue en marcha. Use 'q' para detenerlo de forma "
                      "intencionada o Ctrl-P Ctrl-Q para desconectarse de la consola.", flush=True)
                continue
            eof_times.clear()   # una lectura correcta demuestra que la consola vuelve a estar conectada
            if not line:
                continue

            parts = line.split()
            cmd = parts[0].lower()

            if cmd == "p":
                self.print_panel()
            elif cmd == "s" and len(parts) >= 2:
                ws_id = parts[1].upper()
                duration = int(parts[2]) if len(parts) >= 3 else 10
                self.request_watering("CENTRAL", ws_id, duration)
            elif cmd == "b" and len(parts) >= 2:
                self.block_station(parts[1])
            elif cmd == "a" and len(parts) >= 2:
                self.activate_station(parts[1])
            elif cmd == "r" and len(parts) >= 2:
                ws_id = parts[1]
                loc = " ".join(parts[2:]) if len(parts) >= 3 else "Parque Municipal"
                self.register_station(ws_id, loc)
            elif cmd == "h":
                with self._get_db() as db:
                    total_h = int(db.execute("SELECT COUNT(*) FROM watering_history").fetchone()[0])
                    arg = parts[1].lower() if len(parts) >= 2 else "10"
                    if arg == "all":
                        rows = db.execute("SELECT * FROM watering_history ORDER BY id DESC").fetchall()
                    else:
                        try:
                            lim = max(1, int(arg))
                        except ValueError:
                            lim = 10
                        rows = db.execute("SELECT * FROM watering_history ORDER BY id DESC LIMIT ?", (lim,)).fetchall()
                    print(f"\n{COLOR_BOLD}RIEGOS REGISTRADOS EN BD (mostrando {len(rows)} de {total_h}, más recientes primero):{COLOR_RESET}")
                    for r in rows:
                        print(f" ID:{r['id']} | WS:{r['ws_id']} | Op:{r['operator_id']} | "
                              f"{r['total_vol']:.2f}L en {r['duration_sec']}s ({r['reason']})")
                    print()
            elif cmd == "k" and len(parts) >= 2:
                ws_id = parts[1].upper()
                if not self.revoke_station_keys(ws_id):
                    print(f"[ERROR] No se encontró la estación '{ws_id}' para restaurar/revocar sus claves.")
            elif cmd == "aud":
                with self._get_db() as db:
                    rows = db.execute("SELECT * FROM audit_log ORDER BY id DESC LIMIT 15").fetchall()
                print(f"\n{COLOR_BOLD}REGISTRO ESTRUCTURADO DE AUDITORÍA (ÚLTIMOS EVENTOS):{COLOR_RESET}")
                if not rows:
                    print("  (Sin eventos de auditoría registrados)")
                else:
                    for r in rows:
                        det = f" | {r['details']}" if r["details"] else ""
                        print(f" [{r['timestamp']}] [{r['entity']}@{r['source_ip']}] [{r['action']}] {r['description']}{det}")
                print()
            elif cmd == "w":
                with self.lock:
                    w_status = dict(self.weather_status)
                    w_alerts = dict(self.weather_alerts)
                    all_ids = sorted(set(self.stations.keys()) | set(w_status.keys()))
                print(f"\n{COLOR_BOLD}ESTADO METEOROLÓGICO Y ALERTAS (WM_W):{COLOR_RESET}")
                if not all_ids:
                    print("  (Sin estaciones registradas)")
                else:
                    for wid in all_ids:
                        info = w_status.get(wid) or w_alerts.get(wid)
                        if info:
                            badge = "[ALERTA ACTIVA]" if (wid in w_alerts or info.get("alert")) else "[CLIMA FAVORABLE]"
                            print(f"  • {wid:<7} | Ciudad: {info.get('city', '—'):<14} | "
                                  f"Temp: {float(info.get('temp', 0.0)):>6.2f}ºC | Cond: {info.get('condition', '—'):<10} | "
                                  f"{badge} ({info.get('reason', '')})")
                        else:
                            loc = self.stations.get(wid, {}).get("location", "—")
                            print(f"  • {wid:<7} | Ubicación: {loc:<14} | Sin datos recibidos aún de WM_W")
                print()
            elif cmd == "api":
                sub = parts[1].lower() if len(parts) >= 2 else ""
                if sub == "off":
                    self.api_stop()
                elif sub == "on":
                    self.api_start()
                else:
                    print(f"API_Central: {self.api_status()}")
            elif cmd == "q":
                try:
                    answer = input("¿Detener WM_Central? Se interrumpirá el servicio de riego (s/N): ")
                except (EOFError, KeyboardInterrupt):
                    answer = ""
                if answer.strip().lower() in ("s", "si", "sí"):
                    self.shutdown("detenido desde la consola (q)")
                    break
                print("WM_Central sigue en marcha.")
            else:
                print(help_text)

    def start(self):
        # 0. Canal TLS con los monitores: sin él no se arranca (no hay alternativa en claro)
        try:
            self._tls_ctx = self._init_tls_context()
        except Exception as exc:
            print(f"[CENTRAL] ERROR CRÍTICO DE SEGURIDAD: no se pudo preparar TLS para los monitores ({exc}). "
                  f"Se aborta el inicio para evitar sockets sin cifrar.", file=sys.stderr, flush=True)
            sys.exit(1)

        # 1. Hilo del Servidor de Sockets para monitores
        threading.Thread(target=self.run_socket_server, daemon=True).start()

        # 2. Hilos de Consumidores y Publicadores Kafka
        threading.Thread(target=self.run_kafka_requests_consumer, daemon=True).start()
        threading.Thread(target=self.run_registry_status_poller, daemon=True).start()
        threading.Thread(target=self.run_weather_feed_watchdog, daemon=True).start()
        threading.Thread(target=self.run_kafka_events_consumer, daemon=True).start()
        threading.Thread(target=self.run_kafka_status_publisher, daemon=True).start()

        # 3. API_Central (servidor web) bajo un supervisor que lo relanza si cae (si web_port > 0)
        if self.web_port > 0:
            threading.Thread(target=self.run_api_supervisor, daemon=True).start()

        self.log(f"WM_Central en marcha. Sockets puerto {self.socket_port}, Kafka en {self.kafka_bootstrap}")

        # Parada ordenada con 'docker stop' (SIGTERM). En el contenedor Central es el proceso 1, que
        # ignora las señales sin manejador: sin él Docker tendría que matarlo (SIGKILL) al agotar la espera.
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, self._on_sigterm)

        # Si stdin es interactivo, mostramos el menú CLI; de lo contrario, mantenemos el proceso vivo
        if sys.stdin.isatty():
            self.run_cli_menu()
        else:
            self.log("Modo no interactivo (p. ej. en contenedor Docker o Railway). Panel impreso periódicamente.")
            self._keep_alive_without_console()

    CONSOLE_EOF_WINDOW = 10.0   # s
    CONSOLE_EOF_LIMIT = 3       # EOF seguidos dentro de la ventana => entrada cerrada definitivamente

    def _keep_alive_without_console(self):
        """Mantiene Central en marcha sin leer la consola (sin consumo de CPU). Un Ctrl-C/SIGINT en
        este modo es una parada intencionada y se atiende de forma ordenada."""
        try:
            while self.running:
                time.sleep(30)
                if self.running:
                    self.print_panel()
        except KeyboardInterrupt:
            self.shutdown("SIGINT recibido sin consola interactiva")

    def _on_sigterm(self, signum, frame):
        self.shutdown("señal SIGTERM (p. ej. docker stop)")
        sys.exit(0)

    def shutdown(self, reason: str = ""):
        """Detención ordenada e intencionada de WM_Central (una sola vez)."""
        if self._stopping:
            return
        self._stopping = True
        self.log(f"Deteniendo WM_Central de forma ordenada ({reason}).")
        self.running = False
        with self._api_lock:
            self._api_stopped_by_admin = True   # el supervisor no debe relanzar API_Central
            srv = self._web_server
        if srv is not None:
            try:
                srv.shutdown()
            except Exception:
                pass
        producer = getattr(self, "producer", None)
        for op in ("flush", "close"):
            fn = getattr(producer, op, None)
            if callable(fn):
                try:
                    fn(timeout=3)
                except Exception:
                    pass
        self.log("WM_Central detenido.")


# ==============================================================================
# ENTRADA PRINCIPAL
# ==============================================================================
def main():
    try:
        require_cryptography()
    except RuntimeError as exc:
        print(f"[CENTRAL] ERROR: {exc}", file=sys.stderr)
        sys.exit(1)

    # Detectar puerto web automático si Railway o el entorno define PORT
    env_port = os.getenv("PORT")
    default_web = int(env_port) if env_port and env_port.isdigit() else 8080
    default_db = os.getenv("DB_PATH", "central.db")
    env_kafka = os.getenv("KAFKA_BOOTSTRAP")

    parser = argparse.ArgumentParser(
        description="WM_Central: Módulo central de control de riego WaterManagement."
    )
    parser.add_argument("args", nargs="*", help="[puerto_sockets] [kafka_host:puerto] o [puerto_sockets] [kafka_host] [kafka_puerto]")
    parser.add_argument("--web-port", type=int, default=default_web, help="Puerto para el cuadro de mandos Web (por defecto 8080 o $PORT)")
    parser.add_argument("--db", default=default_db, help="Ruta del fichero SQLite (por defecto central.db o $DB_PATH)")
    parser.add_argument("--cert", default=None,
                        help="Certificado TLS PEM del canal con los monitores (por defecto WM_Central/certs/central_cert.pem)")
    parser.add_argument("--key", default=None,
                        help="Clave privada TLS PEM (por defecto WM_Central/certs/central_key.pem)")
    parser.add_argument("--san", default=os.getenv("WM_CENTRAL_SAN", ""),
                        help="Nombres DNS/IP adicionales del certificado separados por comas, p. ej. el host "
                             "público del despliegue cloud (también: $WM_CENTRAL_SAN)")

    parsed = parser.parse_args()
    raw_args = parsed.args

    if not raw_args:
        print("Uso: python WM_Central.py <puerto_sockets> <kafka_host:puerto> [--web-port PUERTO]")
        print("Ejemplo: python WM_Central.py 5000 localhost:9092")
        sys.exit(1)

    try:
        # Primer argumento: puerto de sockets
        socket_port = int(raw_args[0])
        # Argumentos restantes: Kafka host y puerto
        if len(raw_args) == 2:
            kafka_bootstrap = raw_args[1]
            if kafka_bootstrap == "kafka:19092" and env_kafka:
                kafka_bootstrap = env_kafka
        elif len(raw_args) >= 3:
            kafka_bootstrap = f"{raw_args[1]}:{raw_args[2]}"
        else:
            kafka_bootstrap = env_kafka or "localhost:9092"
    except Exception as e:
        print(f"Error procesando argumentos: {e}")
        sys.exit(1)

    central = WMCentral(
        socket_port=socket_port,
        kafka_bootstrap=kafka_bootstrap,
        web_port=parsed.web_port,
        db_path=parsed.db,
        tls_cert=parsed.cert,
        tls_key=parsed.key,
        tls_san=parsed.san.split(",")
    )
    central.start()


if __name__ == "__main__":
    main()
