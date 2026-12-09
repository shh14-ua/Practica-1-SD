#!/usr/bin/env python3
"""
WM_Registry: Módulo de Registro Seguro de Estaciones de Riego (Release 2).
Funcionalidades:
  - Servidor API REST sobre canal seguro HTTPS/SSL.
  - Gestión de alta (POST / PUT), baja (DELETE) y consulta (GET) de estaciones de riego (WS).
  - Generación segura de credenciales de autenticación para cada estación.
  - Endpoint de verificación de credenciales para consumo por parte de WM_Central.
  - Persistencia de estaciones registradas en base de datos SQLite (registry.db).
  - Interfaz de consola interactiva para el administrador.
  - Recuperación de la identidad de una estación YA registrada desde un equipo nuevo (PCs del laboratorio
    que se borran al apagarse) mediante la frase de recuperación del equipo: Registry guarda solo un
    verificador scrypt de la frase; la recuperación emite una credencial (token caducable) nueva e invalida
    la anterior. Auditada y con límite de intentos fallidos.
"""

import argparse
import getpass
import hashlib
import hmac
import http.server
import json
import os
import re
import socket
import sqlite3
import ssl
import sys
import threading
import time
import unicodedata
from datetime import datetime
from typing import Dict, Any, Optional

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from common import safe_db_path
from wm_crypto import generate_credential, ensure_tls_certificate

STATION_ID_RE = re.compile(r"^WS-\d{2,}$")


class RegistryDatabase:
    """Gestor de persistencia en SQLite para el registro de estaciones."""

    def __init__(self, db_path: str = "registry.db", token_ttl: int = 3600):
        self.db_path = safe_db_path(db_path)
        self.token_ttl = max(1, int(token_ttl))
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_db()

    def _init_db(self):
        with self.lock, self.conn:
            self.conn.execute("""
                CREATE TABLE IF NOT EXISTS registry_stations (
                    id TEXT PRIMARY KEY,
                    location TEXT NOT NULL,
                    credential TEXT NOT NULL,
                    registered_at TEXT NOT NULL,
                    expires_at TEXT,
                    status TEXT NOT NULL
                )
            """)
            cols = {r[1] for r in self.conn.execute("PRAGMA table_info(registry_stations)")}
            if "expires_at" not in cols:
                self.conn.execute("ALTER TABLE registry_stations ADD COLUMN expires_at TEXT")
            # Recuperación de identidad (migración aditiva: no se borra ni se modifica ninguna fila existente).
            #   epoch      número de recuperaciones/transferencias de la identidad (las renovaciones no lo cambian)
            #   holder     equipo que recuperó la identidad por última vez (identificador no secreto)
            if "epoch" not in cols:
                self.conn.execute("ALTER TABLE registry_stations ADD COLUMN epoch INTEGER NOT NULL DEFAULT 0")
            if "holder" not in cols:
                self.conn.execute("ALTER TABLE registry_stations ADD COLUMN holder TEXT")
            if "recovered_at" not in cols:
                self.conn.execute("ALTER TABLE registry_stations ADD COLUMN recovered_at TEXT")
            # Verificador de la frase de recuperación del equipo (una sola fila). Nunca se guarda la frase.
            self.conn.execute("""
                CREATE TABLE IF NOT EXISTS registry_recovery (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    kdf TEXT NOT NULL,
                    salt TEXT NOT NULL,
                    verifier TEXT NOT NULL,
                    set_at TEXT NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1
                )
            """)
            # Auditoría del Registry (sin secretos: nunca credenciales ni frases)
            self.conn.execute("""
                CREATE TABLE IF NOT EXISTS registry_audit (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    event TEXT NOT NULL,
                    ws_id TEXT,
                    ip TEXT,
                    holder TEXT,
                    detail TEXT
                )
            """)

    def _new_expiry_iso(self) -> str:
        from datetime import timedelta
        return (datetime.now() + timedelta(seconds=self.token_ttl)).isoformat(timespec="seconds")

    @staticmethod
    def _is_expired(expires_at: Optional[str]) -> bool:
        if not expires_at:
            return False
        try:
            return datetime.now() > datetime.fromisoformat(expires_at)
        except ValueError:
            return False

    def register_station(self, ws_id: str, location: str, presented_credential: str = "",
                         admin: bool = False) -> Dict[str, Any]:
        """Da de alta una estación nueva o renueva la credencial (token caducable) de una ya registrada.
        - Estación nueva: se crea y se emite una credencial con fecha de caducidad (expires_at).
        - Estación existente: solo se renueva si se acredita con su credencial actual
          (se emite una nueva con nueva caducidad y la anterior deja de ser válida). Sin ella se
          rechaza sin modificar nada ("forbidden"), de modo que conocer el ID no basta.
        - admin=True (consola local del Registry): devuelve la credencial existente sin cambios."""
        clean_id = ws_id.strip().upper()
        now = datetime.now().isoformat(timespec="seconds")
        expires_at = self._new_expiry_iso()
        with self.lock, self.conn:
            row = self.conn.execute(
                "SELECT * FROM registry_stations WHERE id = ?", (clean_id,)
            ).fetchone()

            if row:
                if admin:
                    return {"id": clean_id, "location": row["location"], "credential": row["credential"],
                            "created": False, "renewed": False, "registered_at": row["registered_at"],
                            "expires_at": row["expires_at"]}
                if not presented_credential or not hmac.compare_digest(
                        row["credential"].encode("utf-8"), presented_credential.strip().encode("utf-8")):
                    return {"id": clean_id, "forbidden": True}
                credential = generate_credential(prefix=f"CRED-{clean_id}")
                self.conn.execute(
                    "UPDATE registry_stations SET location = ?, credential = ?, expires_at = ?, status = 'ACTIVE' WHERE id = ?",
                    (location, credential, expires_at, clean_id)
                )
                return {
                    "id": clean_id,
                    "location": location,
                    "credential": credential,
                    "created": False,
                    "renewed": True,
                    "registered_at": row["registered_at"],
                    "expires_at": expires_at
                }
            else:
                credential = generate_credential(prefix=f"CRED-{clean_id}")
                self.conn.execute(
                    "INSERT INTO registry_stations (id, location, credential, registered_at, expires_at, status) "
                    "VALUES (?, ?, ?, ?, ?, 'ACTIVE')",
                    (clean_id, location, credential, now, expires_at)
                )
                return {
                    "id": clean_id,
                    "location": location,
                    "credential": credential,
                    "created": True,
                    "renewed": False,
                    "registered_at": now,
                    "expires_at": expires_at
                }

    def unregister_station(self, ws_id: str, presented_credential: str = "", admin: bool = False) -> str:
        """Da de baja una estación eliminando su registro.
        Por REST exige la credencial actual de la estación; desde la consola local (admin=True) no.
        Devuelve 'deleted', 'not_found' o 'forbidden'."""
        clean_id = ws_id.strip().upper()
        with self.lock, self.conn:
            row = self.conn.execute(
                "SELECT credential FROM registry_stations WHERE id = ?", (clean_id,)
            ).fetchone()
            if not row:
                return "not_found"
            if not admin and (not presented_credential or not hmac.compare_digest(
                    row["credential"].encode("utf-8"), presented_credential.strip().encode("utf-8"))):
                return "forbidden"
            self.conn.execute("DELETE FROM registry_stations WHERE id = ?", (clean_id,))
            return "deleted"

    def get_station(self, ws_id: str, include_credential: bool = False) -> Optional[Dict[str, Any]]:
        clean_id = ws_id.strip().upper()
        with self.lock:
            row = self.conn.execute(
                "SELECT * FROM registry_stations WHERE id = ?", (clean_id,)
            ).fetchone()
            if row:
                data = dict(row)
                data["expired"] = self._is_expired(data.get("expires_at"))
                if not include_credential:
                    data.pop("credential", None)
                    data.pop("holder", None)
                return data
        return None

    def list_stations(self, include_credential: bool = False) -> list:
        with self.lock:
            rows = self.conn.execute(
                "SELECT id, location, credential, registered_at, expires_at, status, epoch, recovered_at "
                "FROM registry_stations ORDER BY id"
            ).fetchall()
            result = []
            for r in rows:
                item = dict(r)
                item["expired"] = self._is_expired(item.get("expires_at"))
                if not include_credential:
                    item.pop("credential", None)
                result.append(item)
            return result

    def check_credential(self, ws_id: str, credential: str) -> str:
        """Clasifica una credencial: VALID, EXPIRED, INVALID, NOT_REGISTERED o INACTIVE.
        EXPIRED solo se devuelve si la credencial coincide con la vigente (caducidad del token
        legítimo); una credencial que no coincide es INVALID aunque la vigente haya caducado."""
        clean_id = ws_id.strip().upper()
        clean_cred = credential.strip()
        with self.lock:
            row = self.conn.execute(
                "SELECT credential, expires_at, status FROM registry_stations WHERE id = ?", (clean_id,)
            ).fetchone()
        if not row:
            return "NOT_REGISTERED"
        if row["status"] != "ACTIVE":
            return "INACTIVE"
        if not clean_cred or not hmac.compare_digest(row["credential"].encode("utf-8"),
                                                     clean_cred.encode("utf-8")):
            return "INVALID"
        if self._is_expired(row["expires_at"]):
            return "EXPIRED"
        return "VALID"

    def verify_credential(self, ws_id: str, credential: str) -> bool:
        return self.check_credential(ws_id, credential) == "VALID"

    def get_epoch(self, ws_id: str) -> int:
        with self.lock:
            row = self.conn.execute("SELECT epoch FROM registry_stations WHERE id = ?",
                                    (ws_id.strip().upper(),)).fetchone()
        return int(row["epoch"] or 0) if row else 0

    # ------------------------------------------------------------------------------------------
    # Auditoría del Registry
    # ------------------------------------------------------------------------------------------
    def audit(self, event: str, ws_id: Optional[str] = None, ip: Optional[str] = None,
              holder: Optional[str] = None, detail: str = ""):
        with self.lock, self.conn:
            self.conn.execute(
                "INSERT INTO registry_audit (ts, event, ws_id, ip, holder, detail) VALUES (?, ?, ?, ?, ?, ?)",
                (datetime.now().isoformat(timespec="seconds"), event, ws_id, ip, holder, detail[:300])
            )

    def list_audit(self, limit: int = 50) -> list:
        with self.lock:
            rows = self.conn.execute(
                "SELECT ts, event, ws_id, ip, holder, detail FROM registry_audit ORDER BY id DESC LIMIT ?",
                (max(1, int(limit)),)
            ).fetchall()
        return [dict(r) for r in reversed(rows)]

    # ------------------------------------------------------------------------------------------
    # Frase de recuperación del equipo
    #   Verificador: scrypt(NFC(frase), sal aleatoria de 16 bytes, N=2^14, r=8, p=1, 32 bytes).
    #   Solo el administrador la fija o la cambia (orden local --set-recovery-passphrase); la API REST
    #   únicamente la comprueba. Cambiarla invalida la anterior al instante.
    # ------------------------------------------------------------------------------------------
    RECOVERY_MIN_LEN = 16
    SCRYPT_PARAMS = {"n": 2 ** 14, "r": 8, "p": 1}

    @classmethod
    def _passphrase_bytes(cls, passphrase: str) -> bytes:
        # NFC: la misma frase escrita con teclados/sistemas distintos produce los mismos bytes
        return unicodedata.normalize("NFC", passphrase or "").encode("utf-8")

    @classmethod
    def _scrypt(cls, passphrase: str, salt: bytes, params: Dict[str, int]) -> bytes:
        return hashlib.scrypt(cls._passphrase_bytes(passphrase), salt=salt, n=params["n"], r=params["r"],
                              p=params["p"], dklen=32, maxmem=64 * 1024 * 1024)

    def set_recovery_passphrase(self, passphrase: str, actor: str = "admin-local"):
        if len(passphrase or "") < self.RECOVERY_MIN_LEN:
            raise ValueError(f"la frase de recuperación debe tener al menos {self.RECOVERY_MIN_LEN} caracteres")
        salt = os.urandom(16)
        params = dict(self.SCRYPT_PARAMS)
        verifier = self._scrypt(passphrase, salt, params).hex()
        kdf = f"scrypt:n={params['n']},r={params['r']},p={params['p']}"
        now = datetime.now().isoformat(timespec="seconds")
        with self.lock, self.conn:
            replaced = self.conn.execute("SELECT 1 FROM registry_recovery WHERE id = 1").fetchone() is not None
            self.conn.execute(
                "INSERT INTO registry_recovery (id, kdf, salt, verifier, set_at, enabled) VALUES (1, ?, ?, ?, ?, 1) "
                "ON CONFLICT(id) DO UPDATE SET kdf = excluded.kdf, salt = excluded.salt, "
                "verifier = excluded.verifier, set_at = excluded.set_at, enabled = 1",
                (kdf, salt.hex(), verifier, now)
            )
        self.audit("RECOVERY_PASSPHRASE_CHANGED" if replaced else "RECOVERY_PASSPHRASE_SET", ip=actor,
                   detail="Frase de recuperación " + ("sustituida (la anterior deja de valer)" if replaced
                                                      else "establecida"))

    def disable_recovery(self, actor: str = "admin-local") -> bool:
        with self.lock, self.conn:
            cur = self.conn.execute("UPDATE registry_recovery SET enabled = 0 WHERE id = 1 AND enabled = 1")
            changed = cur.rowcount > 0
        if changed:
            self.audit("RECOVERY_DISABLED", ip=actor, detail="Recuperación por frase deshabilitada")
        return changed

    def recovery_status(self) -> Dict[str, Any]:
        with self.lock:
            row = self.conn.execute("SELECT set_at, enabled FROM registry_recovery WHERE id = 1").fetchone()
        return {"enabled": bool(row and row["enabled"]), "set_at": row["set_at"] if row else None}

    def check_passphrase(self, passphrase: str) -> Optional[bool]:
        """True/False según la frase; None si la recuperación no está configurada o está deshabilitada."""
        with self.lock:
            row = self.conn.execute("SELECT kdf, salt, verifier, enabled FROM registry_recovery WHERE id = 1").fetchone()
        if not row or not row["enabled"]:
            return None
        try:
            params = {k: int(v) for k, v in (kv.split("=") for kv in row["kdf"].split(":", 1)[1].split(","))}
            candidate = self._scrypt(passphrase or "", bytes.fromhex(row["salt"]), params)
        except (ValueError, KeyError, IndexError):
            return False
        return hmac.compare_digest(candidate, bytes.fromhex(row["verifier"]))

    def recover_station(self, ws_id: str, holder: str, transfer: bool = False) -> Dict[str, Any]:
        """Emite una credencial nueva para una estación YA registrada (la frase ya se ha comprobado).
        No crea estaciones ni reactiva bajas. Si el token vigente pertenece a otro equipo (identidad
        posiblemente en uso), exige transfer=True. La credencial anterior deja de ser válida al instante
        y 'epoch' aumenta: Central cierra la sesión del Monitor anterior y le responde TRANSFERRED."""
        clean_id = ws_id.strip().upper()
        with self.lock, self.conn:
            row = self.conn.execute("SELECT * FROM registry_stations WHERE id = ?", (clean_id,)).fetchone()
            if not row:
                return {"id": clean_id, "result": "NOT_REGISTERED"}
            if row["status"] != "ACTIVE":
                return {"id": clean_id, "result": "INACTIVE"}
            token_live = not self._is_expired(row["expires_at"]) and bool(row["expires_at"])
            other_holder = (row["holder"] or "") != holder
            in_use = token_live and other_holder
            if in_use and not transfer:
                return {"id": clean_id, "result": "IN_USE", "expires_at": row["expires_at"]}
            credential = generate_credential(prefix=f"CRED-{clean_id}")
            expires_at = self._new_expiry_iso()
            epoch = int(row["epoch"] or 0) + 1
            now = datetime.now().isoformat(timespec="seconds")
            self.conn.execute(
                "UPDATE registry_stations SET credential = ?, expires_at = ?, epoch = ?, holder = ?, "
                "recovered_at = ? WHERE id = ?",
                (credential, expires_at, epoch, holder, now, clean_id)
            )
        return {"id": clean_id, "result": "TRANSFERRED" if in_use else "RECOVERED", "credential": credential,
                "expires_at": expires_at, "epoch": epoch, "location": row["location"]}


class RecoveryRateLimiter:
    """Límite de intentos fallidos de la frase de recuperación (en memoria).
    - Por IP: MAX_PER_IP fallos en WINDOW s bloquean esa IP hasta que el fallo más antiguo sale de la ventana.
    - Global: MAX_GLOBAL fallos en WINDOW s (de cualquier IP) bloquean toda recuperación (fuerza bruta
      distribuida). Solo afecta a la recuperación: alta, renovación, verificación y Central siguen igual.
    Un acierto limpia los fallos de esa IP."""
    WINDOW = 15 * 60
    MAX_PER_IP = 5
    MAX_GLOBAL = 20

    def __init__(self, window: Optional[float] = None, max_per_ip: Optional[int] = None,
                 max_global: Optional[int] = None):
        self.window = window or self.WINDOW
        self.max_per_ip = max_per_ip or self.MAX_PER_IP
        self.max_global = max_global or self.MAX_GLOBAL
        self._fails: Dict[str, list] = {}
        self._lock = threading.Lock()

    def _prune(self, now: float):
        for ip in list(self._fails):
            self._fails[ip] = [t for t in self._fails[ip] if now - t < self.window]
            if not self._fails[ip]:
                del self._fails[ip]

    def retry_after(self, ip: str) -> int:
        """Segundos hasta poder reintentar (0 = permitido)."""
        now = time.time()
        with self._lock:
            self._prune(now)
            mine = self._fails.get(ip, [])
            waits = []
            if len(mine) >= self.max_per_ip:
                waits.append(self.window - (now - mine[-self.max_per_ip]))
            everyone = sorted(t for lst in self._fails.values() for t in lst)
            if len(everyone) >= self.max_global:
                waits.append(self.window - (now - everyone[-self.max_global]))
            return int(max(waits)) + 1 if waits else 0

    def failure(self, ip: str):
        with self._lock:
            if ip not in self._fails and len(self._fails) >= 10000:
                self._fails.pop(next(iter(self._fails)))
            self._fails.setdefault(ip, []).append(time.time())

    def should_report(self, ip: str, interval: float = 60.0) -> bool:
        """True como máximo una vez cada 'interval' s por IP (auditoría de peticiones bloqueadas)."""
        now = time.time()
        with self._lock:
            reported = getattr(self, "_reported", None)
            if reported is None:
                reported = self._reported = {}
            if now - reported.get(ip, 0.0) < interval:
                return False
            if ip not in reported and len(reported) >= 10000:
                reported.pop(next(iter(reported)))
            reported[ip] = now
            return True

    def success(self, ip: str):
        with self._lock:
            self._fails.pop(ip, None)


class RegistryRequestHandler(http.server.BaseHTTPRequestHandler):
    """Manejador de la API REST HTTPS para el registro seguro."""

    server_instance = None  # Se asigna en el constructor de WMRegistry

    def log_message(self, format, *args):
        # Silenciamos el log por defecto para no saturar la consola interactiva
        pass

    def _send_json(self, status_code: int, data: Any):
        payload = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
        self.end_headers()
        self.wfile.write(payload)

    def do_OPTIONS(self):
        self.send_response(200)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
        self.end_headers()

    def do_GET(self):
        reg = self.server_instance
        path = self.path.split("?")[0].rstrip("/")

        if path in ("/api/stations", "/stations"):
            stations = reg.db.list_stations()
            self._send_json(200, {"status": "ok", "count": len(stations), "stations": stations})
        elif path.startswith("/api/stations/") or path.startswith("/stations/"):
            ws_id = path.split("/")[-1].upper()
            st = reg.db.get_station(ws_id)
            if st:
                self._send_json(200, {"status": "ok", "station": st})
            else:
                self._send_json(404, {"status": "error", "message": f"Estación '{ws_id}' no encontrada"})
        elif path in ("/api/recovery", "/recovery"):
            # Solo indica si la recuperación por frase está disponible (nunca datos de la frase)
            self._send_json(200, {"status": "ok", **reg.db.recovery_status()})
        elif path in ("", "/"):
            self._send_json(200, {
                "service": "WM_Registry",
                "version": "2.0 (Release 2)",
                "security": "HTTPS / TLS",
                "endpoints": [
                    "POST   /api/stations     - Alta (id, location) o renovación (id, location, credential actual)",
                    "PUT    /api/stations/:id - Igual que POST (alta o renovación)",
                    "GET    /api/stations     - Listar estaciones registradas (sin credenciales)",
                    "GET    /api/stations/:id - Consultar una estación",
                    "DELETE /api/stations/:id - Baja de una estación (cuerpo: credential actual)",
                    "POST   /api/verify       - Verificar credencial (id, credential)",
                    "GET    /api/recovery     - ¿Está disponible la recuperación por frase?",
                    "POST   /api/recover      - Recuperar estaciones registradas (ids, passphrase, holder, transfer_ids)"
                ]
            })
        else:
            self._send_json(404, {"status": "error", "message": "Ruta no encontrada"})

    MAX_BODY = 64 * 1024

    def _read_json_body(self) -> Optional[Dict[str, Any]]:
        """Lee y decodifica el cuerpo JSON. Devuelve None (y responde 400/413) si es inválido."""
        try:
            content_len = int(self.headers.get("Content-Length", 0) or 0)
        except ValueError:
            self._send_json(400, {"status": "error", "message": "Cabecera Content-Length inválida"})
            return None
        if content_len < 0 or content_len > self.MAX_BODY:
            self._send_json(413, {"status": "error", "message": "Cuerpo de petición demasiado grande o inválido"})
            return None
        body = self.rfile.read(content_len).decode("utf-8", errors="replace") if content_len else ""
        try:
            data = json.loads(body) if body else {}
        except Exception:
            self._send_json(400, {"status": "error", "message": "Cuerpo de petición no es JSON válido"})
            return None
        if not isinstance(data, dict):
            self._send_json(400, {"status": "error", "message": "El cuerpo debe ser un objeto JSON"})
            return None
        return data

    def _client_ip(self) -> str:
        return self.client_address[0] if self.client_address else "desconocida"

    def _handle_register(self, data: Dict[str, Any]):
        """Alta de una estación nueva o renovación de credencial (requiere la credencial actual)."""
        reg = self.server_instance
        ws_id = str(data.get("id") or data.get("ws_id") or "").strip().upper()
        location = str(data.get("location") or "Parque Municipal").strip()
        presented = str(data.get("credential") or "").strip()

        if not ws_id:
            self._send_json(400, {"status": "error", "message": "Falta el campo obligatorio 'id'"})
            return
        if not STATION_ID_RE.fullmatch(ws_id):
            self._send_json(400, {
                "status": "error",
                "message": f"Formato de ID inválido: '{ws_id}'. Debe ser WS- seguido de dígitos (ej: WS-01)"
            })
            return

        result = reg.db.register_station(ws_id, location, presented_credential=presented)
        client_ip = self._client_ip()
        if result.get("forbidden"):
            reg.db.audit("RENEW_REJECTED", ws_id, client_ip, detail="Ya registrada y sin credencial actual válida")
            reg.log(f"Alta/renovación RECHAZADA para {ws_id} desde {client_ip}: ya registrada y sin credencial actual válida.")
            self._send_json(403, {
                "status": "error",
                "message": (f"La estación {ws_id} ya está registrada. Para renovar su credencial debe presentar "
                            f"la credencial actual. Si se ha perdido, recupere la estación con la frase de "
                            f"recuperación del equipo (deploy/lab.sh recover).")
            })
            return

        reg.db.audit("REGISTERED" if result["created"] else "RENEWED", ws_id, client_ip,
                     detail=f"Ubicación: {location}")
        if result["created"]:
            reg.log(f"Alta procesada para estación {ws_id} ({location}) desde {client_ip}. Credencial emitida.")
            message = f"Estación {ws_id} dada de alta con éxito en el Registro"
        else:
            reg.log(f"Credencial RENOVADA para estación {ws_id} ({location}) desde {client_ip}.")
            message = f"Credencial de la estación {ws_id} renovada. La anterior deja de ser válida"
        self._send_json(201 if result["created"] else 200, {"status": "ok", "message": message, "data": result})

    HOLDER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
    MAX_RECOVER_IDS = 99

    def _handle_recover(self, data: Dict[str, Any]):
        """POST /api/recover {"ids": ["WS-01", ...], "passphrase": "...", "holder": "equipo",
                              "transfer_ids": ["WS-03"]}
        Recupera estaciones YA registradas: emite credenciales nuevas (tokens caducables) e invalida las
        anteriores. Nunca crea estaciones (el alta sigue siendo la del Monitor) ni las reactiva.
        Respuestas: 200 con un resultado por estación (RECOVERED, TRANSFERRED, IN_USE, NOT_REGISTERED,
        INACTIVE); 401 frase incorrecta; 429 demasiados intentos; 503 recuperación no configurada."""
        reg = self.server_instance
        client_ip = self._client_ip()
        raw_ids = data.get("ids", data.get("id"))
        ids = raw_ids if isinstance(raw_ids, list) else [raw_ids] if raw_ids else []
        ids = [str(x or "").strip().upper() for x in ids]
        holder = str(data.get("holder") or "").strip()
        transfer_raw = data.get("transfer_ids") or []
        passphrase = data.get("passphrase")
        if not ids or len(ids) > self.MAX_RECOVER_IDS or not all(STATION_ID_RE.fullmatch(x) for x in ids):
            self._send_json(400, {"status": "error",
                                  "message": "'ids' debe ser una lista de 1 a 99 identificadores WS-NN"})
            return
        if not self.HOLDER_RE.fullmatch(holder):
            self._send_json(400, {"status": "error",
                                  "message": "'holder' (identificador del equipo) obligatorio: letras, dígitos, '.', '_' o '-'"})
            return
        if not isinstance(transfer_raw, list) or not isinstance(passphrase, str) or not passphrase:
            self._send_json(400, {"status": "error", "message": "Campos 'passphrase' (texto) y 'transfer_ids' (lista) no válidos"})
            return
        transfer = {str(x or "").strip().upper() for x in transfer_raw}

        wait = reg.recovery_limiter.retry_after(client_ip)
        if wait:
            # Se audita como máximo una vez por minuto e IP (un atacante no puede llenar la base de datos)
            if reg.recovery_limiter.should_report(client_ip):
                reg.db.audit("RECOVERY_THROTTLED", ",".join(ids)[:120], client_ip, holder,
                             f"Recuperación bloqueada temporalmente por intentos fallidos ({wait} s)")
                reg.log(f"Recuperación BLOQUEADA desde {client_ip}: demasiados intentos fallidos (reintentar en {wait} s).")
            self.send_response(429)
            payload = json.dumps({"status": "error", "retry_after": wait,
                                  "message": f"Demasiados intentos fallidos. Espere {wait} s."}).encode("utf-8")
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Retry-After", str(wait))
            self.end_headers()
            self.wfile.write(payload)
            return

        ok = reg.db.check_passphrase(passphrase)
        if ok is None:
            reg.db.audit("RECOVERY_UNAVAILABLE", ",".join(ids)[:120], client_ip, holder,
                         "Recuperación por frase no configurada o deshabilitada")
            self._send_json(503, {"status": "error",
                                  "message": "Recuperación por frase no configurada en WM_Registry (la establece el administrador)"})
            return
        if not ok:
            reg.recovery_limiter.failure(client_ip)
            reg.db.audit("RECOVERY_FAILED", ",".join(ids)[:120], client_ip, holder, "Frase de recuperación incorrecta")
            reg.log(f"Recuperación RECHAZADA desde {client_ip} ({', '.join(ids)}): frase incorrecta.")
            self._send_json(401, {"status": "error", "message": "Frase de recuperación incorrecta"})
            return
        reg.recovery_limiter.success(client_ip)

        results = []
        for ws_id in dict.fromkeys(ids):
            res = reg.db.recover_station(ws_id, holder, transfer=ws_id in transfer)
            outcome = res["result"]
            if outcome in ("RECOVERED", "TRANSFERRED"):
                reg.db.audit("IDENTITY_" + outcome, ws_id, client_ip, holder,
                             f"Credencial nueva emitida (epoch {res['epoch']}); la anterior deja de ser válida")
                reg.log(f"Identidad de {ws_id} {'TRANSFERIDA' if outcome == 'TRANSFERRED' else 'RECUPERADA'} "
                        f"desde {client_ip} (equipo {holder}, epoch {res['epoch']}). Credencial anterior invalidada.")
            elif outcome == "IN_USE":
                reg.db.audit("RECOVERY_IN_USE", ws_id, client_ip, holder,
                             "Identidad en uso por otro equipo: se requiere confirmar la transferencia")
            else:
                reg.db.audit("RECOVERY_REFUSED", ws_id, client_ip, holder, f"Motivo: {outcome}")
            results.append(res)
        self._send_json(200, {"status": "ok", "results": results})

    def do_POST(self):
        reg = self.server_instance
        path = self.path.split("?")[0].rstrip("/")

        data = self._read_json_body()
        if data is None:
            return

        # Alta de estación: POST /api/stations
        if path in ("/api/stations", "/stations", "/api/register"):
            self._handle_register(data)

        # Recuperación de estaciones registradas con la frase del equipo: POST /api/recover
        elif path in ("/api/recover", "/recover"):
            self._handle_recover(data)

        # Verificación de credencial: POST /api/verify
        elif path in ("/api/verify", "/verify"):
            ws_id = str(data.get("id") or "").strip().upper()
            credential = str(data.get("credential") or "").strip()

            if not ws_id or not credential:
                self._send_json(400, {"status": "error", "message": "Campos 'id' y 'credential' son obligatorios"})
                return

            reason = reg.db.check_credential(ws_id, credential)
            is_valid = reason == "VALID"
            st = reg.db.get_station(ws_id) if is_valid else None
            self._send_json(200, {
                "status": "ok",
                "valid": is_valid,
                # Motivo (VALID, EXPIRED, INVALID, NOT_REGISTERED, INACTIVE): permite a Central
                # distinguir un token caducado (renovable por la WS) de una credencial inválida
                "reason": reason,
                "ws_id": ws_id,
                "location": st["location"] if st else None,
                # Número de recuperaciones/transferencias de la identidad (dato no secreto): Central lo usa
                # para invalidar la sesión de un Monitor cuya identidad se ha transferido a otro equipo
                "epoch": int(st.get("epoch") or 0) if st else None
            })
        else:
            self._send_json(404, {"status": "error", "message": "Endpoint no encontrado"})

    def do_PUT(self):
        # PUT /api/stations/{id}: alta o renovación (mismas reglas que POST /api/stations)
        path = self.path.split("?")[0].rstrip("/")
        if path.startswith("/api/stations/") or path.startswith("/stations/"):
            data = self._read_json_body()
            if data is None:
                return
            data["id"] = path.split("/")[-1].upper()
            self._handle_register(data)
        else:
            self._send_json(404, {"status": "error", "message": "Endpoint no encontrado"})

    def do_DELETE(self):
        # DELETE /api/stations/{id} con cuerpo {"credential": "..."}: baja solicitada por la propia estación
        reg = self.server_instance
        path = self.path.split("?")[0].rstrip("/")
        if path.startswith("/api/stations/") or path.startswith("/stations/"):
            data = self._read_json_body()
            if data is None:
                return
            ws_id = path.split("/")[-1].upper()
            outcome = reg.db.unregister_station(ws_id, presented_credential=str(data.get("credential") or ""))
            client_ip = self._client_ip()
            reg.db.audit({"deleted": "UNREGISTERED", "forbidden": "UNREGISTER_REJECTED"}.get(outcome, "UNREGISTER_NOT_FOUND"),
                         ws_id, client_ip)
            if outcome == "deleted":
                reg.log(f"Baja procesada para la estación {ws_id} desde {client_ip}")
                self._send_json(200, {"status": "ok", "message": f"Estación {ws_id} dada de baja del Registro"})
            elif outcome == "forbidden":
                reg.log(f"Baja RECHAZADA para {ws_id} desde {client_ip}: credencial ausente o inválida.")
                self._send_json(403, {"status": "error",
                                      "message": f"Baja denegada: se requiere la credencial actual de {ws_id}"})
            else:
                self._send_json(404, {"status": "error", "message": f"Estación {ws_id} no estaba registrada"})
        else:
            self._send_json(404, {"status": "error", "message": "Endpoint no encontrado"})


class TLSThreadingHTTPServer(http.server.ThreadingHTTPServer):
    """Servidor HTTPS con un hilo por conexión y handshake TLS dentro de ese hilo.

    Antes el socket de escucha se envolvía con TLS, de modo que el handshake se hacía dentro de
    accept() en el único hilo del servidor y sin timeout: una conexión TCP que no completaba TLS
    (escáner, cliente en claro o conexión abierta sin enviar nada) bloqueaba a todos los demás.

    Ahora:
      - accept() solo acepta TCP y entrega la conexión a un hilo nuevo inmediatamente.
      - Cada hilo negocia TLS con HANDSHAKE_TIMEOUT; si no termina, se cierra solo esa conexión.
      - La petición HTTP posterior tiene REQUEST_TIMEOUT, para que no quede un hilo retenido.
      - Como máximo MAX_CONNECTIONS conexiones simultáneas: las que excedan el límite se cierran
        al instante en lugar de crear hilos sin control.
    El certificado, la versión de TLS y la lógica de la API REST no cambian.
    """

    daemon_threads = True
    request_queue_size = 128
    HANDSHAKE_TIMEOUT = 10.0
    REQUEST_TIMEOUT = 30.0
    MAX_CONNECTIONS = 64

    def __init__(self, server_address, handler_class, ssl_ctx: ssl.SSLContext, log=None,
                 handshake_timeout: Optional[float] = None, request_timeout: Optional[float] = None,
                 max_connections: Optional[int] = None):
        self.ssl_ctx = ssl_ctx
        self._log = log or (lambda msg: None)
        self.handshake_timeout = handshake_timeout or self.HANDSHAKE_TIMEOUT
        self.request_timeout = request_timeout or self.REQUEST_TIMEOUT
        self._slots = threading.BoundedSemaphore(max_connections or self.MAX_CONNECTIONS)
        super().__init__(server_address, handler_class)

    def verify_request(self, request, client_address) -> bool:
        # Se ejecuta en el hilo de accept(): nunca espera (adquisición no bloqueante)
        if self._slots.acquire(blocking=False):
            return True
        self._log(f"Conexión rechazada desde {client_address[0]}: demasiadas conexiones simultáneas.")
        return False

    def process_request(self, request, client_address):
        try:
            super().process_request(request, client_address)
        except Exception:
            self._slots.release()  # el hilo no llegó a arrancar: libera su plaza
            raise

    def _tls_handshake(self, request, client_address):
        """Negocia TLS con timeout. Devuelve el socket cifrado o None (la conexión queda cerrada)."""
        tls = None
        request.settimeout(self.handshake_timeout)
        try:
            tls = self.ssl_ctx.wrap_socket(request, server_side=True, do_handshake_on_connect=False)
            tls.do_handshake()
        except (ssl.SSLError, OSError) as exc:
            reason = getattr(exc, "reason", None) or str(exc) or exc.__class__.__name__
            self._log(f"Conexión rechazada desde {client_address[0]}: TLS no negociado ({reason}).")
            for s in (tls, request):
                if s is not None:
                    try:
                        s.close()
                    except OSError:
                        pass
            return None
        tls.settimeout(self.request_timeout)
        return tls

    def process_request_thread(self, request, client_address):
        conn = request
        try:
            tls = self._tls_handshake(request, client_address)
            if tls is None:
                return
            conn = tls
            self.finish_request(tls, client_address)
        except Exception:
            self.handle_error(conn, client_address)
        finally:
            self.shutdown_request(conn)
            self._slots.release()


class WMRegistry:
    """Módulo principal WM_Registry."""

    DEFAULT_SAN = ("localhost", "registry", "127.0.0.1")

    def __init__(self, port: int = 5500, db_path: str = "registry.db",
                 cert_file: Optional[str] = None, key_file: Optional[str] = None,
                 san: Optional[list] = None, token_ttl: Optional[int] = None):
        self.port = port
        # Nombres/IP que cubrirá el certificado (además de los locales por defecto).
        # Deben incluir el host/IP con el que los clientes contactan con el Registry.
        extra = [x.strip() for x in (san or []) if x and x.strip()]
        self.san_names = list(dict.fromkeys(list(self.DEFAULT_SAN) + extra))
        default_ttl = int(os.getenv("WM_REGISTRY_TOKEN_TTL", "3600") or "3600")
        self.token_ttl = token_ttl if token_ttl is not None else default_ttl
        self.db = RegistryDatabase(db_path, token_ttl=self.token_ttl)
        self.recovery_limiter = RecoveryRateLimiter()
        self.running = True

        # Configuración SSL/TLS
        base_dir = os.path.dirname(os.path.abspath(__file__))
        self.cert_file = cert_file or os.path.join(base_dir, "certs", "registry_cert.pem")
        self.key_file = key_file or os.path.join(base_dir, "certs", "registry_key.pem")

        RegistryRequestHandler.server_instance = self

    def log(self, msg: str):
        print(f"[{time.strftime('%H:%M:%S')}] [WM_REGISTRY] {msg}", flush=True)

    def _restrict_key_permissions(self):
        """Deja la clave privada legible y modificable solo por su propietario (0600)."""
        try:
            if os.stat(self.key_file).st_mode & 0o777 != 0o600:
                os.chmod(self.key_file, 0o600)
                self.log(f"Permisos de la clave privada corregidos a 0600 ({self.key_file}).")
        except OSError as exc:
            self.log(f"Aviso: no se pudieron restringir los permisos de la clave privada ({exc}).")

    def _ensure_tls_certificates(self):
        """Asegura el par certificado/clave RSA-2048 para HTTPS usando wm_crypto.ensure_tls_certificate."""
        try:
            generated = ensure_tls_certificate(
                self.cert_file, self.key_file, "WM_Registry", self.san_names
            )
            if generated:
                cert_dir = os.path.dirname(os.path.abspath(self.cert_file))
                self.log(f"Certificado TLS y clave privada generados correctamente en {cert_dir} "
                         f"(válido para: {', '.join(self.san_names)})")
                self.log(f"Copie {self.cert_file} a los clientes (WM_WS_M y WM_Central) para que validen el Registry.")
            else:
                self._restrict_key_permissions()
        except Exception as gen_err:
            raise RuntimeError(
                f"No se pudieron generar los certificados TLS para WM_Registry: {gen_err}"
            ) from gen_err

    def run_server(self):
        self._ensure_tls_certificates()

        server_address = ("0.0.0.0", self.port)

        # TLS/HTTPS obligatorio (sin fallback a HTTP sin cifrar). El socket de escucha queda en TCP:
        # el handshake TLS de cada conexión se negocia en su propio hilo (TLSThreadingHTTPServer),
        # para que un cliente que no complete TLS no bloquee el accept() de los demás.
        ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        try:
            ssl_ctx.load_cert_chain(self.cert_file, self.key_file)
        except Exception as e:
            raise RuntimeError(
                f"ERROR CRÍTICO DE SEGURIDAD: No se pudo iniciar WM_Registry en HTTPS ({e}). "
                f"Se aborta el inicio para evitar comunicación HTTP sin cifrar."
            ) from e
        httpd = TLSThreadingHTTPServer(server_address, RegistryRequestHandler, ssl_ctx, log=self.log)
        self.httpd = httpd

        self.log(f"Servidor de Registro iniciado en HTTPS://0.0.0.0:{self.port}/")
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            httpd.server_close()

    def run_cli(self):
        """Menú de consola interactivo para gestionar el Registro."""
        time.sleep(0.5)
        print("\n" + "=" * 60)
        print("  WM_REGISTRY - Panel de Control del Registro Seguro")
        print("  Comandos disponibles:")
        print("    l               -> Listar estaciones registradas")
        print("    r <ID> [ubic]   -> Dar de alta una estación (ej: r WS-01 Madrid)")
        print("    d <ID>          -> Dar de baja una estación (ej: d WS-01)")
        print("    c <ID>          -> Consultar la credencial completa de una estación (dato secreto)")
        print("    q               -> Salir")
        print("=" * 60 + "\n")

        while self.running:
            try:
                line = sys.stdin.readline()
                if not line:
                    break
                parts = line.strip().split()
                if not parts:
                    continue
                cmd = parts[0].lower()

                if cmd == "l":
                    stations = self.db.list_stations(include_credential=True)
                    print(f"\n--- Estaciones registradas ({len(stations)}) ---")
                    for s in stations:
                        exp_str = f"Caduca: {s.get('expires_at') or '—'}" + (" [CADUCADO]" if s.get("expired") else "")
                        # Listado general con la credencial enmascarada (la consola queda en 'docker logs');
                        # la completa solo con 'c <ID>'
                        print(f"  • ID: {s['id']:<8} | Ubicación: {s['location']:<20} | Credencial: {mask_credential(s['credential'])} | {exp_str} | Estado: {s['status']}")
                    print()
                elif cmd == "r" and len(parts) >= 2:
                    ws_id = parts[1].upper()
                    loc = " ".join(parts[2:]) if len(parts) > 2 else "Parque Central"
                    res = self.db.register_station(ws_id, loc, admin=True)
                    print(f"[OK] Estación {ws_id} registrada. Credencial: {res['credential']} (Caduca: {res.get('expires_at') or '—'})")
                elif cmd == "d" and len(parts) >= 2:
                    ws_id = parts[1].upper()
                    if self.db.unregister_station(ws_id, admin=True) == "deleted":
                        print(f"[OK] Estación {ws_id} dada de baja del Registro.")
                    else:
                        print(f"[ERROR] Estación {ws_id} no encontrada.")
                elif cmd == "c" and len(parts) >= 2:
                    ws_id = parts[1].upper()
                    st = self.db.get_station(ws_id, include_credential=True)
                    if st:
                        print("[AVISO] Credencial secreta: no la comparta ni la deje en capturas.")
                        print(f"Estación: {st['id']} | Ubicación: {st['location']} | Credencial: {st['credential']} | Caduca: {st.get('expires_at') or '—'}")
                    else:
                        print(f"Estación {ws_id} no encontrada.")
                elif cmd == "q":
                    print("Cerrando WM_Registry...")
                    os._exit(0)
                else:
                    print("Comando no reconocido. Use 'l', 'r <ID> [ubic]', 'd <ID>', 'c <ID>', 'q'.")
            except Exception as e:
                print(f"Error procesando comando: {e}")


def mask_credential(value: str) -> str:
    """Credencial reconocible pero inservible: prefijo CRED-WS-NN y últimos 4 caracteres."""
    if not value:
        return "—"
    head = value[:len("CRED-WS-00-")] if value.startswith("CRED-") else ""
    return f"{head}****{value[-4:]}" if len(value) > len(head) + 8 else "****"


def read_new_passphrase() -> str:
    """Frase nueva: por terminal sin eco y dos veces; sin terminal, primera línea de la entrada estándar
    (para automatizar; nunca como argumento, que quedaría en el historial y en la lista de procesos)."""
    if sys.stdin.isatty():
        first = getpass.getpass("Nueva frase de recuperación del equipo (no se mostrará): ")
        if getpass.getpass("Repita la frase: ") != first:
            raise ValueError("las dos frases no coinciden")
        return first
    line = sys.stdin.readline()
    if not line:
        raise ValueError("no se recibió la frase")
    return line.rstrip("\r\n")


def admin_command(args) -> int:
    db = RegistryDatabase(args.db)
    try:
        if args.set_recovery_passphrase:
            db.set_recovery_passphrase(read_new_passphrase())
            print("[WM_REGISTRY] Frase de recuperación establecida (solo se guarda su verificador scrypt). "
                  "Las credenciales vigentes de las estaciones no cambian.")
        elif args.disable_recovery:
            changed = db.disable_recovery()
            print("[WM_REGISTRY] Recuperación por frase " + ("DESHABILITADA." if changed else "ya estaba deshabilitada."))
        elif args.recovery_status:
            st = db.recovery_status()
            print(f"[WM_REGISTRY] Recuperación por frase: {'HABILITADA' if st['enabled'] else 'NO disponible'}"
                  + (f" (frase establecida el {st['set_at']})" if st["set_at"] else ""))
        else:
            for ev in db.list_audit(args.audit):
                print(f"{ev['ts']}  {ev['event']:<28} {ev['ws_id'] or '-':<10} {ev['ip'] or '-':<16} "
                      f"{ev['holder'] or '-':<24} {ev['detail'] or ''}")
        return 0
    except (ValueError, KeyboardInterrupt, EOFError) as exc:
        print(f"[WM_REGISTRY] ERROR: {exc or 'cancelado'}. No se ha modificado nada.", file=sys.stderr)
        return 1
    finally:
        db.conn.close()


def main():
    parser = argparse.ArgumentParser(description="WM_Registry: Servicio de Registro Seguro (HTTPS API REST)")
    parser.add_argument("port", nargs="?", type=int, default=5500, help="Puerto HTTPS (por defecto 5500)")
    parser.add_argument("--db", default="registry.db", help="Ruta de la base de datos SQLite (por defecto registry.db)")
    parser.add_argument("--cert", default=None, help="Ruta del certificado SSL PEM")
    parser.add_argument("--key", default=None, help="Ruta de la clave privada SSL PEM")
    parser.add_argument("--san", default=os.getenv("WM_REGISTRY_SAN", ""),
                        help="Nombres DNS/IP adicionales del certificado separados por comas "
                             "(ej: 192.168.1.20,registry.miapp.com). También: $WM_REGISTRY_SAN")
    parser.add_argument("--token-ttl", type=int, default=None,
                        help="Tiempo de validez en segundos de las credenciales/tokens emitidos (por defecto 3600 o $WM_REGISTRY_TOKEN_TTL)")
    admin = parser.add_argument_group(
        "administración de la recuperación (orden local: se ejecuta, actúa sobre --db y termina; no arranca el servidor)")
    admin.add_argument("--set-recovery-passphrase", action="store_true",
                       help="Establece o cambia la frase de recuperación del equipo (se pide dos veces sin eco; "
                            "la anterior deja de valer)")
    admin.add_argument("--disable-recovery", action="store_true",
                       help="Deshabilita la recuperación por frase (p. ej. si se ha comprometido)")
    admin.add_argument("--recovery-status", action="store_true", help="Indica si la recuperación está disponible")
    admin.add_argument("--audit", type=int, metavar="N", default=None,
                       help="Muestra los últimos N eventos de auditoría del Registry")
    args = parser.parse_args()

    if args.set_recovery_passphrase or args.disable_recovery or args.recovery_status or args.audit is not None:
        sys.exit(admin_command(args))

    registry = WMRegistry(port=args.port, db_path=args.db, cert_file=args.cert, key_file=args.key,
                          san=args.san.split(","), token_ttl=args.token_ttl)

    # Iniciar servidor HTTPS en un hilo
    server_thread = threading.Thread(target=registry.run_server, daemon=True)
    server_thread.start()

    # Si la consola es interactiva, abrimos el menú CLI; si no, mantenemos vivo el proceso
    if sys.stdin.isatty():
        registry.run_cli()
    else:
        while True:
            time.sleep(1)


if __name__ == "__main__":
    main()
