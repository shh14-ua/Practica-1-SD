#!/usr/bin/env python3
"""
WM_WS_M: Monitor de la Estación de Riego (Release 2 - Seguridad y API REST).
Funcionalidades:
  - Registro seguro previo en WM_Registry a través de canal cifrado HTTPS/SSL.
  - Recepción y almacenamiento de credenciales seguras de acceso otorgadas por el Registry.
  - Conexión por socket cliente TLS hacia WM_Central (validando su certificado) y autenticación mediante credenciales.
  - Recepción de la clave de cifrado simétrico ÚNICA asignada por la Central.
  - Cifrado simétrico de todas las comunicaciones por socket hacia la Central.
  - Detección y gestión de revocación de claves por supuesta vulnerabilidad.
  - Servidor de socket TCP local (solo 127.0.0.1) para conectar y supervisar al motor de la estación (WM_WS_E).
  - Transmisión de la clave simétrica y del ID de estación al Engine conectado.
  - Menú interactivo por consola (opciones de registro, autenticación y diagnóstico).
"""

import argparse
import json
import os
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
from typing import Optional

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from common import (
    install_menu_redraw,
    client_handshake, server_handshake, request_socket,
    parse_addr, COLOR_BOLD, COLOR_RESET
)
from wm_crypto import (
    encrypt_message, decrypt_message, is_encrypted, is_valid_symmetric_key, require_cryptography,
    key_fingerprint
)

DEFAULT_REGISTRY_CA = os.getenv(
    "WM_REGISTRY_CA", os.path.join(ROOT_DIR, "WM_Registry", "certs", "registry_cert.pem")
)
DEFAULT_CENTRAL_CA = os.getenv(
    "WM_CENTRAL_CA", os.path.join(ROOT_DIR, "WM_Central", "certs", "central_cert.pem")
)
# El Engine se ejecuta en la misma máquina que su Monitor: el enlace (por el que viaja la clave
# simétrica) solo escucha en la interfaz local para que ningún equipo remoto pueda hacerse pasar por Engine.
ENGINE_LINK_HOST = "127.0.0.1"
DEFAULT_CRED_DIR = os.getenv("WM_WS_CRED_DIR", os.path.join(ROOT_DIR, "WM_WS", ".credentials"))


def mask_secret(value: Optional[str]) -> str:
    """Identifica un secreto en logs y consola sin revelar ningún fragmento: huella SHA-256 corta."""
    if not value:
        return "—"
    return f"huella {key_fingerprint(value)[:8]}"


class WSMonitor:
    def __init__(self, engine_port: int, central_addr: str, ws_id: str,
                 location: str = "Parque Municipal", registry_url: str = "https://localhost:5500",
                 registry_ca: Optional[str] = None, cred_file: Optional[str] = None,
                 central_ca: Optional[str] = None):
        self.engine_port = engine_port
        self.central_host, self.central_port = parse_addr(central_addr)
        # Certificado de Central usado como CA de confianza para validar el canal TLS
        self.central_ca = central_ca or DEFAULT_CENTRAL_CA
        self.ws_id = ws_id.strip().upper()
        self.location = location
        self.registry_url = registry_url.rstrip("/")
        # Certificado del Registry usado como CA de confianza para validar el canal HTTPS
        self.registry_ca = registry_ca or DEFAULT_REGISTRY_CA
        self.running = True

        # Credenciales obtenidas de WM_Registry (Release 2), persistidas en un fichero local (0600)
        # para que un reinicio del Monitor no obligue a una baja administrativa.
        self.cred_file = cred_file or os.path.join(DEFAULT_CRED_DIR, f"{self.ws_id}.cred")
        self.credential: Optional[str] = self._load_credential()
        # Tras una baja voluntaria no se vuelve a dar de alta automáticamente (solo con la opción 'r')
        self.deregistered: bool = False
        # True si Central indica que la identidad de esta WS se ha transferido a otro equipo (recuperación
        # con la frase del equipo): no se reintenta automáticamente con la credencial sustituida. Si el
        # fichero de credencial cambia (p. ej. 'deploy/lab.sh recover' en este equipo), se usa la nueva.
        self.transferred: bool = False

        # Clave simétrica única asignada por WM_Central tras autenticación (Release 2)
        self.symmetric_key: Optional[str] = None
        self.key_revoked: bool = False

        self.central_sock: Optional[socket.socket] = None
        self.engine_sock: Optional[socket.socket] = None
        # El bucle de monitorización y el menú usan los mismos sockets: cada petición/respuesta
        # se hace en exclusión mutua para no mezclar tramas (orden de adquisición: central -> engine)
        self.central_lock = threading.RLock()
        self.engine_lock = threading.RLock()
        self.leak_active = True
        self.leak_reason: str = "NO_ENGINE"
        self.central_blocked: bool = False
        self.engine_block_synced: Optional[bool] = None
        # True mientras Central y esta WS no se entienden por discrepancia de la clave simétrica
        # (BAD_KEY): se informa al Engine y se limpia con el primer intercambio correcto. Nunca se
        # cambia ni se renueva la clave automáticamente por este motivo.
        self.channel_bad_key: bool = False
        self._log_ts: dict = {}

    def log(self, msg: str):
        print(f"[{time.strftime('%H:%M:%S')}] [MONITOR {self.ws_id}] {msg}", flush=True)

    def _log_throttled(self, key: str, msg: str, interval: float = 10.0):
        """Muestra un aviso repetitivo (p. ej. en cada reintento de conexión) como máximo cada 'interval' s."""
        now = time.time()
        if now - self._log_ts.get(key, 0.0) >= interval:
            self._log_ts[key] = now
            self.log(msg)

    # --------------------------------------------------------------------------
    # 1. REGISTRO SEGURO EN WM_REGISTRY (HTTPS / REST)
    # --------------------------------------------------------------------------
    def _registry_ssl_context(self) -> ssl.SSLContext:
        """Contexto TLS que valida el certificado del Registry (cadena y nombre de host)."""
        if not os.path.isfile(self.registry_ca):
            raise FileNotFoundError(
                f"No se encuentra el certificado del Registry ({self.registry_ca}). "
                f"Cópielo desde WM_Registry o indique su ruta con --registry-ca."
            )
        return ssl.create_default_context(cafile=self.registry_ca)

    def _read_credential_file(self) -> Optional[str]:
        try:
            with open(self.cred_file, "r", encoding="utf-8") as f:
                value = f.read().strip()
                return value or None
        except OSError:
            return None

    def _load_credential(self) -> Optional[str]:
        value = self._read_credential_file()
        # Último contenido del fichero conocido por este Monitor (leído o escrito por él): permite distinguir
        # una credencial escrita por otro proceso (deploy/lab.sh recover) de un guardado propio fallido
        self._cred_file_seen = value
        return value

    def _save_credential(self, value: str):
        try:
            os.makedirs(os.path.dirname(self.cred_file) or ".", exist_ok=True)
            fd = os.open(self.cred_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(value)
            try:
                os.chmod(self.cred_file, 0o600)
            except OSError:
                pass
            self._cred_file_seen = value
        except OSError as exc:
            self.log(f"Aviso: no se pudo guardar la credencial en {self.cred_file} ({exc}).")

    def _reload_credential_if_changed(self) -> bool:
        """Si OTRO proceso ha escrito en el fichero una credencial distinta (recuperada en este equipo con
        deploy/lab.sh recover), se adopta. Un guardado propio fallido no hace volver a una credencial antigua."""
        current = self._read_credential_file()
        if current and current != self.credential and current != getattr(self, "_cred_file_seen", None):
            self._cred_file_seen = current
            self.credential = current
            self.transferred = False
            self.log(f"Nueva credencial detectada en {self.cred_file} ({mask_secret(current)}): "
                     f"se reanuda la autenticación en WM_Central.")
            return True
        return False

    def _delete_credential_file(self):
        try:
            os.remove(self.cred_file)
        except OSError:
            pass

    def _registry_request(self, method: str, path: str, body: dict):
        """Petición HTTPS al Registry validando su certificado. Devuelve (código, json)."""
        req = urllib.request.Request(
            f"{self.registry_url}{path}",
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method=method
        )
        try:
            with urllib.request.urlopen(req, context=self._registry_ssl_context(), timeout=4.0) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8") or "{}")
        except urllib.error.HTTPError as err:
            try:
                return err.code, json.loads(err.read().decode("utf-8") or "{}")
            except Exception:
                return err.code, {}

    def register_in_registry(self) -> bool:
        """Alta en WM_Registry por HTTPS (con validación de certificado).
        Si ya hay credencial se presenta para renovarla; el Registry emite una nueva."""
        self.log(f"Conectando a WM_Registry en {self.registry_url} vía HTTPS seguro...")
        # El fichero es la referencia: puede contener una credencial recuperada en este equipo después
        # de arrancar el Monitor (deploy/lab.sh recover)
        self._reload_credential_if_changed()
        payload = {"id": self.ws_id, "location": self.location}
        if self.credential:
            payload["credential"] = self.credential
        try:
            status, data = self._registry_request("POST", "/api/stations", payload)
        except Exception as exc:
            self.log(f"WM_Registry no responde. Fallo de conexión segura con WM_Registry ({exc}). Reintentando...")
            return False

        if status in (200, 201):
            new_cred = (data.get("data") or {}).get("credential")
            if not new_cred:
                self.log("Respuesta del Registry sin credencial. Alta no completada.")
                return False
            self.credential = new_cred
            self._save_credential(new_cred)
            self.deregistered = False
            accion = "Alta completada" if status == 201 else "Credencial renovada"
            self.log(f"¡{accion} en WM_Registry! Credencial obtenida: {mask_secret(self.credential)}")
            return True
        if status == 403:
            self.log(f"WM_Registry RECHAZÓ el alta: {data.get('message', 'credencial actual requerida')}")
            return False
        self.log(f"Error al registrar en WM_Registry: Código HTTP {status} ({data.get('message', '')})")
        return False

    def deregister_from_registry(self) -> bool:
        """Baja voluntaria de la estación en WM_Registry presentando su credencial actual."""
        if not self.credential:
            self.log("No hay credencial: la estación no está dada de alta desde este Monitor.")
            return False
        try:
            status, data = self._registry_request("DELETE", f"/api/stations/{self.ws_id}",
                                                  {"credential": self.credential})
        except Exception as exc:
            self.log(f"Fallo de conexión segura con WM_Registry ({exc}).")
            return False
        if status == 200 or status == 404:
            self.log("Estación dada de baja en WM_Registry." if status == 200
                     else "La estación ya no figuraba en WM_Registry.")
            self.credential = None
            self._delete_credential_file()
            self.deregistered = True
            # Sin registro no puede seguir prestando servicio: se cierra la sesión con Central
            with self.central_lock:
                self._close_central_sock()
                self.symmetric_key = None
                self._send_key_to_engine()  # CLEAR_KEY: sin registro el Engine no conserva la clave
            return True
        self.log(f"WM_Registry rechazó la baja (HTTP {status}): {data.get('message', '')}")
        return False

    # --------------------------------------------------------------------------
    # 2. CONEXIÓN Y AUTENTICACIÓN EN CENTRAL (CON CREDENCIALES Y CLAVE SIMÉTRICA)
    # --------------------------------------------------------------------------
    def _central_ssl_context(self) -> ssl.SSLContext:
        """Contexto TLS que valida el certificado de Central (cadena y nombre de host)."""
        if not os.path.isfile(self.central_ca):
            raise FileNotFoundError(
                f"No se encuentra el certificado de Central ({self.central_ca}). "
                f"Cópielo desde WM_Central o indique su ruta con --central-ca."
            )
        return ssl.create_default_context(cafile=self.central_ca)

    def _wrap_central_tls(self, sock: socket.socket) -> socket.socket:
        """Negocia TLS con Central comprobando que el certificado cubre el host al que se conecta."""
        return self._central_ssl_context().wrap_socket(sock, server_hostname=self.central_host)

    def _close_central_sock(self):
        if self.central_sock:
            try: self.central_sock.close()
            except Exception: pass
        self.central_sock = None

    def ensure_central_connection(self, manual: bool = False, _renewed: bool = False) -> bool:
        """Conecta por TLS con Central y se autentica con la credencial del Registry.
        Tras una revocación de claves solo se re-autentica desde el menú (manual=True: opciones 'k' o 'a').
        Si Central indica TOKEN_EXPIRED (y no hay revocación) renueva la credencial una vez en WM_Registry
        presentando la actual y reintenta la autenticación (_renewed evita bucles)."""
        with self.central_lock:
            if self.central_sock is not None and self.symmetric_key is not None:
                return True

            if self.transferred:
                if not self._reload_credential_if_changed():
                    if not manual:
                        return False
                    self.log("La identidad de esta estación está transferida a otro equipo. Para recuperarla en "
                             "este equipo: ./deploy/lab.sh recover (pide la frase de recuperación del equipo).")
                    return False

            if self.key_revoked and not manual:
                return False

            # Si aún no tenemos credencial de Registry, realizamos el alta primero
            # (salvo tras una baja voluntaria: entonces solo se da de alta con la opción 'r')
            if not self.credential:
                if self.deregistered or not self.register_in_registry():
                    return False

            self._close_central_sock()
            sock = None
            try:
                raw = socket.create_connection((self.central_host, self.central_port), timeout=5.0)
                try:
                    sock = self._wrap_central_tls(raw)
                except Exception:
                    raw.close()
                    raise
                client_handshake(sock)
                sock.settimeout(6.0)

                # Enviamos solicitud de autenticación con la credencial del Registry (Release 2)
                auth_msg = f"AUTH#{self.ws_id}#{self.credential}#{self.location}"
                resp = request_socket(sock, auth_msg)

                if resp.startswith("STATUS#REVOKED"):
                    # Claves revocadas (p. ej. mientras este Monitor estaba desconectado o tras reiniciarlo):
                    # la credencial actual ya no vale; no se reintenta hasta la opción 'k'
                    sock.close()
                    self.log("Central RECHAZÓ la autenticación: claves revocadas. Estación FUERA DE SERVICIO. "
                             "Use la opción 'k' para renovar la credencial y obtener nuevas claves.")
                    self.symmetric_key = None
                    self.key_revoked = True
                    self.central_blocked = True
                    self._send_key_to_engine()  # CLEAR_KEY
                    return False

                if not resp.startswith("STATUS#OK#"):
                    sock.close()
                    code = resp.split("#")[2] if resp.startswith("STATUS#KO#") and resp.count("#") >= 3 else ""
                    if code == "TOKEN_EXPIRED":
                        # Caducidad simple del token: Central ya ha descartado una revocación (prevalece
                        # REVOKED), pero se comprueba también aquí: nunca se renueva tras una revocación.
                        if self.key_revoked or self.deregistered or _renewed:
                            self._log_throttled("auth_expired", "Central DENEGÓ la autenticación: token caducado "
                                                "en WM_Registry. Use la opción 'r' para renovar la credencial.")
                            return False
                        self.log("Token caducado en WM_Registry. Renovando la credencial automáticamente...")
                        if not self.register_in_registry():
                            return False
                        self.log("Credencial renovada. Reintentando la autenticación en WM_Central...")
                        return self.ensure_central_connection(manual=manual, _renewed=True)
                    if code == "TRANSFERRED":
                        self.transferred = True
                        self.symmetric_key = None
                        self.central_blocked = True
                        self._send_key_to_engine()  # CLEAR_KEY: el Engine deja de usar la clave anterior
                        self.log("Central DENEGÓ la autenticación: la identidad de esta estación se ha TRANSFERIDO "
                                 "a otro equipo. Este Monitor deja de prestar servicio y no reintenta "
                                 "(para recuperarla aquí: ./deploy/lab.sh recover).")
                        return False
                    if code == "REGISTRY_UNAVAILABLE":
                        self._log_throttled("auth_registry", "WM_Registry no responde: Central no puede verificar "
                                            "la credencial. Reintentando...")
                    elif code == "INVALID_CREDENTIAL":
                        self._log_throttled("auth_invalid", "Central DENEGÓ la autenticación: credencial inválida "
                                            "o estación no registrada en WM_Registry. Use la opción 'r' para "
                                            "darse de alta.")
                    else:
                        self._log_throttled("auth_other", f"Central DENEGÓ la autenticación: {resp}")
                    return False

                parts = resp.split("#")
                # Parts: STATUS, OK, <sym_key>, <mensaje>
                if len(parts) < 4 or not is_valid_symmetric_key(parts[2].strip()):
                    self.log("Central aceptó la autenticación pero no envió una clave simétrica válida. "
                             "Se cierra la conexión.")
                    sock.close()
                    return False

                self.symmetric_key = parts[2].strip()
                self.key_revoked = False
                self.channel_bad_key = False
                self.log(f"Autenticado en Central (canal TLS) con éxito. Clave simétrica única recibida "
                         f"({mask_secret(self.symmetric_key)})")
                self.central_sock = sock
                self.central_blocked = "#BLOCKED" in resp
                # Tras autenticarse se envía al Engine el estado explícito que indica Central (BLOCKED o
                # ACTIVE): pudo bloquearse por Kafka sin que este Monitor lo supiera (p. ej. BLOCK de una
                # revocación durante un corte de red con Central)
                with self.engine_lock:
                    self.engine_block_synced = not self.central_blocked
                self.leak_active = None

                # Transmitimos la clave simétrica al Engine si ya está conectado
                self._send_key_to_engine()
                return True

            except ssl.SSLCertVerificationError as exc:
                self.log(f"Certificado de WM_Central NO VÁLIDO ({exc.verify_message}). Conexión rechazada.")
            except (OSError, ConnectionError) as exc:
                self.log(f"Imposible conectar con WM_Central ({exc}). Reintentando conexión...")
            if sock is not None:
                try: sock.close()
                except Exception: pass
            return False

    @staticmethod
    def _is_plaintext_control_reply(resp: str) -> bool:
        """Respuestas de Central que pueden llegar sin cifrar (siempre dentro de TLS) porque no hay una
        clave común con la que cifrarlas: revocación de claves (STATUS#REVOKED) y errores de control
        STATUS#KO (clave inválida / fallo de integridad, no autenticado, mensaje no cifrado...).
        Las respuestas operativas (OK, OK#BLOCKED...) deben llegar cifradas."""
        return resp.startswith("STATUS#REVOKED") or resp.startswith("STATUS#KO#")

    def send_to_central(self, msg: str) -> bool:
        """
        Envía un mensaje a CENTRAL cifrándolo simétricamente si la clave está activa.
        Descifra la respuesta recibida y detecta revocaciones de clave.
        """
        with self.central_lock:
            if not self.ensure_central_connection():
                return False

            outgoing_msg = msg
            if self.symmetric_key:
                outgoing_msg = encrypt_message(self.symmetric_key, msg)

            try:
                resp = request_socket(self.central_sock, outgoing_msg)

                # Si la respuesta viene cifrada, la desciframos
                if is_encrypted(resp) and self.symmetric_key:
                    decrypted = decrypt_message(self.symmetric_key, resp)
                    if decrypted is not None:
                        resp = decrypted
                    else:
                        self.channel_bad_key = True
                        self.log("Mensajes con WM_Central no comprensibles. Error al descifrar respuesta de Central (discrepancia de clave simétrica).")
                        return False
                elif not self._is_plaintext_control_reply(resp):
                    # Respuesta operativa sin cifrar: no se aplica. Se descarta la sesión para que el
                    # siguiente envío se re-autentique por TLS y obtenga una clave nueva.
                    self.log("Respuesta de WM_Central sin cifrar rechazada: se exige cifrado simétrico. "
                             "Se restablece la sesión con Central.")
                    self._close_central_sock()
                    return False

                # Detección de fallo de integridad / clave distinta reportado por Central
                if "Fallo de integridad" in resp or "Mensajes no comprensibles" in resp:
                    self.channel_bad_key = True
                    self.log(f"Mensajes con WM_Central no comprensibles. Central rechazó la trama por discrepancia de clave simétrica ({resp}).")
                    return False

                if self.channel_bad_key:
                    self.channel_bad_key = False
                    self.log("Comunicación cifrada con WM_Central restablecida: la clave simétrica vuelve a coincidir.")

                # Detección de revocación de claves por supuesta vulnerabilidad (Release 2)
                if "REVOKED" in resp:
                    self.log("¡ATENCIÓN! Central REVOCÓ las claves simétricas de esta estación. Estación en "
                             "FUERA DE SERVICIO. Use la opción 'k' para re-autenticarse y obtener nuevas claves.")
                    self.symmetric_key = None
                    self._saved_good_key = None
                    self.key_revoked = True
                    self.channel_bad_key = False
                    self.central_blocked = True
                    self._close_central_sock()
                    self._send_key_to_engine()  # CLEAR_KEY: el Engine deja de usar la clave revocada
                    return False

                self.central_blocked = "#BLOCKED" in resp
                return "OK" in resp

            except (OSError, ConnectionError):
                self.log("Imposible conectar con WM_Central. Se perdió la conexión al transmitir mensaje.")
                self._close_central_sock()
                return False

    def toggle_bad_key(self):
        """Simula un cambio unilateral de la clave simétrica en la estación (o la restaura)
        para demostrar en la corrección el fallo 'Mensajes no comprensibles' y su recuperación."""
        from wm_crypto import generate_symmetric_key
        with self.central_lock:
            saved = getattr(self, "_saved_good_key", None)
            if saved:
                self.symmetric_key = saved
                self._saved_good_key = None
                self.log(f"[SIMULACIÓN] Clave simétrica legítima RESTAURADA ({mask_secret(self.symmetric_key)}). "
                         f"La comunicación con WM_Central volverá a la normalidad.")
                self._send_key_to_engine()
            elif self.symmetric_key:
                self._saved_good_key = self.symmetric_key
                self.symmetric_key = generate_symmetric_key()
                self.log(f"[SIMULACIÓN] Clave simétrica alterada unilateralmente en la WS ({mask_secret(self.symmetric_key)}). "
                         f"Se producirá incidencia de 'Mensajes no comprensibles' con WM_Central. Pulse 'x' de nuevo para restaurar.")
                self._send_key_to_engine()
            else:
                self.log("No hay clave simétrica activa para alterar (autentíquese primero en Central).")

    def reauthenticate(self):
        """Opción de menú para renovar credencial y volver a autenticarse tras revocación de claves."""
        self.log("Iniciando proceso de re-autenticación y obtención de nuevas claves...")
        with self.central_lock:
            self._close_central_sock()
            self.symmetric_key = None

            # 1. Renovar o confirmar registro en Registry
            if self.register_in_registry():
                # 2. Conectar y autenticar en Central
                if self.ensure_central_connection(manual=True):
                    self.log("Re-autenticación exitosa. Nuevas claves simétricas en funcionamiento.")
                else:
                    self.log("Fallo al autenticar en Central con las nuevas credenciales.")
            else:
                self.log("Fallo al contactar con WM_Registry.")

    # --------------------------------------------------------------------------
    # 3. COMUNICACIÓN CON ENGINE (WM_WS_E)
    # --------------------------------------------------------------------------
    def _send_key_to_engine(self):
        """Sincroniza la clave simétrica con el Engine por el enlace local: SET_KEY con la clave
        vigente o CLEAR_KEY si no hay ninguna (revocada, baja o aún sin autenticar)."""
        with self.engine_lock:
            if self.engine_sock:
                msg = f"SET_KEY#{self.symmetric_key}" if self.symmetric_key else "CLEAR_KEY"
                try:
                    request_socket(self.engine_sock, msg)
                except Exception:
                    pass

    def _central_flag(self, central_ok: bool) -> str:
        """Estado del enlace con Central para el Engine: OK, NO_CENTRAL o BAD_KEY (conectado pero
        con mensajes no comprensibles por discrepancia de la clave simétrica)."""
        if not central_ok:
            return "NO_CENTRAL"
        return "BAD_KEY" if self.channel_bad_key else "OK"

    def _build_health_cmd(self, central_ok: bool) -> str:
        base_flag = self._central_flag(central_ok)
        if self.engine_block_synced != self.central_blocked:
            if self.central_blocked:
                return f"HEALTH#{base_flag}#BLOCKED"
            if self.engine_block_synced is not None:
                return f"HEALTH#{base_flag}#ACTIVE"
        return f"HEALTH#{base_flag}"

    def _sync_engine_block_if_needed(self, central_ok: bool):
        with self.engine_lock:
            if self.engine_sock is None or self.engine_block_synced == self.central_blocked:
                return
            try:
                cmd = f"HEALTH#{self._central_flag(central_ok)}#{'BLOCKED' if self.central_blocked else 'ACTIVE'}"
                request_socket(self.engine_sock, cmd)
                self.engine_block_synced = self.central_blocked
            except (OSError, ConnectionError):
                pass

    # --------------------------------------------------------------------------
    # 4. BUCLE PRINCIPAL DE MONITORIZACIÓN
    # --------------------------------------------------------------------------
    def run(self):
        """Alias de compatibilidad con pruebas de la Release 1."""
        return self.run_monitoring_loop()

    def run_monitoring_loop(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((ENGINE_LINK_HOST, self.engine_port))
        srv.listen(1)
        srv.settimeout(1.0)
        self.log(f"Servidor de sockets escuchando en {ENGINE_LINK_HOST}:{self.engine_port} (solo local) "
                 f"a la espera de WM_WS_E...")

        tick = 0
        while self.running:
            # Mantener conexión y autenticación con CENTRAL
            central_ok = self.ensure_central_connection()

            # Aceptar conexión del Engine si no está conectado
            if self.engine_sock is None:
                try:
                    c, addr = srv.accept()
                    server_handshake(c)
                    c.settimeout(3.0)
                    resp = request_socket(c, f"ASSIGN#{self.ws_id}")
                    if "OK" in resp:
                        with self.engine_lock:
                            self.engine_sock = c
                            self.engine_block_synced = None
                        self.log(f"Engine conectado desde {addr} y asignado con ID {self.ws_id}")
                        self._send_key_to_engine()
                    else:
                        c.close()
                except (OSError, ConnectionError):
                    pass
            else:
                time.sleep(1.0)

            health = "KO"
            leak_reason = "NO_ENGINE"

            with self.engine_lock:
                if self.engine_sock:
                    try:
                        health_cmd = self._build_health_cmd(central_ok)
                        health = request_socket(self.engine_sock, health_cmd)
                        self.engine_block_synced = self.central_blocked
                        leak_reason = "OK" if health == "OK" else "SENSOR_KO"
                    except (OSError, ConnectionError):
                        self.log("El Engine dejó de responder a la comprobación de salud.")
                        try: self.engine_sock.close()
                        except Exception: pass
                        self.engine_sock = None
                        self.engine_block_synced = None
                        health = "KO"
                        leak_reason = "NO_ENGINE"

            prev_reason = self.leak_reason
            self.leak_reason = leak_reason
            current_is_leak = (health != "OK")

            # Notificar cambios de salud / averías a Central
            if current_is_leak != self.leak_active or (current_is_leak and leak_reason != prev_reason):
                if current_is_leak:
                    self.log(f"¡AVERÍA / FUGA DETECTADA! ({leak_reason}) Notificando a CENTRAL (cifrado)...")
                    if self.send_to_central(f"LEAK#{self.ws_id}#{leak_reason}"):
                        self.leak_active = True
                        self._sync_engine_block_if_needed(central_ok)
                else:
                    self.log("Avería resuelta (salud OK). Notificando a CENTRAL (cifrado)...")
                    if self.send_to_central(f"FIXED#{self.ws_id}"):
                        self.leak_active = False
                        self._sync_engine_block_if_needed(central_ok)

            # Latido periódico PING cada 3 ticks (3 segundos) cifrado simétricamente
            tick += 1
            if tick % 3 == 0:
                state_code = "KO" if current_is_leak else "OK"
                if self.send_to_central(f"PING#{self.ws_id}#{state_code}#{leak_reason}"):
                    self._sync_engine_block_if_needed(central_ok)

    # --------------------------------------------------------------------------
    # 5. MENÚ INTERACTIVO EN CONSOLA (SEGÚN ESPECIFICACIÓN PÁG. 4)
    # --------------------------------------------------------------------------
    def _menu_text(self) -> str:
        lines = [
            "=" * 60,
            f"  {COLOR_BOLD}MONITOR ESTACIÓN {self.ws_id} — MENÚ DE CONTROL{COLOR_RESET}",
            "  Opciones disponibles:",
            "    r  -> Registrarse en WM_Registry.",
            "    b  -> Darse de baja en WM_Registry.",
            "    a  -> Autenticarse en Central.",
            "    k  -> Re-autenticarse tras una revocación de claves.",
            "    x  -> Simular clave errónea (pulsar otra vez para restaurarla).",
            "    s  -> Ver estado de seguridad.",
            "    q  -> Cerrar Monitor.",
            "  Para dejar el menú sin cerrar el Monitor (lab.sh attach / docker attach): Ctrl-P Ctrl-Q",
            "=" * 60,
        ]
        return "\n" + "\n".join(lines) + "\n\n"

    def run_cli_menu(self):
        time.sleep(0.5)
        print(self._menu_text(), end="", flush=True)
        # Al conectarse con 'docker attach' (deploy/lab.sh attach) se recibe SIGWINCH: se vuelve a mostrar el menú
        install_menu_redraw(self._menu_text)

        while self.running:
            try:
                line = sys.stdin.readline()
                if not line:
                    break
                cmd = line.strip().lower()

                if cmd == "r":
                    self.register_in_registry()
                elif cmd == "b":
                    self.deregister_from_registry()
                elif cmd == "a":
                    self.ensure_central_connection(manual=True)
                elif cmd == "k":
                    self.reauthenticate()
                elif cmd == "x":
                    self.toggle_bad_key()
                elif cmd == "s":
                    print(f"\n--- ESTADO DE SEGURIDAD [{self.ws_id}] ---")
                    print(f"  • Ubicación:      {self.location}")
                    print(f"  • Registry URL:   {self.registry_url}")
                    print(f"  • Credencial:     {mask_secret(self.credential) if self.credential else 'No registrada aún'}")
                    print(f"  • CA del Registry:{self.registry_ca}")
                    print(f"  • CA de Central:  {self.central_ca}")
                    print(f"  • Clave simétrica:{mask_secret(self.symmetric_key) if self.symmetric_key else 'Sin clave / Revocada'}")
                    print(f"  • Clave revocada: {'SÍ (Fuera de Servicio)' if self.key_revoked else 'NO'}")
                    print(f"  • Identidad:      {'TRANSFERIDA a otro equipo (sin servicio)' if self.transferred else 'En este equipo'}")
                    print(f"  • Central Socket: {'Conectado' if self.central_sock else 'Desconectado'}")
                    print(f"  • Engine Socket:  {'Conectado' if self.engine_sock else 'Desconectado'}\n")
                elif cmd == "q":
                    print("Cerrando WM_WS_M...")
                    self.running = False
                    os._exit(0)
                elif cmd:
                    print("Opción no válida. Use 'r', 'b', 'a', 'k', 'x', 's' o 'q'.")
            except Exception as e:
                print(f"Error procesando comando: {e}")


def main():
    try:
        require_cryptography()
    except RuntimeError as exc:
        print(f"[MONITOR] ERROR: {exc}", file=sys.stderr)
        sys.exit(1)

    parser = argparse.ArgumentParser(description="WM_WS_M: Monitor de la Estación de Riego (Release 2)")
    parser.add_argument("args", nargs="*", help="[puerto_engine] [central_host:puerto] [ws_id]")
    parser.add_argument("--loc", default="Parque Municipal", help="Ubicación física de la estación")
    parser.add_argument("--registry", default="https://localhost:5500", help="URL de WM_Registry (HTTPS)")
    parser.add_argument("--registry-ca", default=None,
                        help="Certificado del Registry para validar HTTPS (por defecto $WM_REGISTRY_CA o "
                             "WM_Registry/certs/registry_cert.pem)")
    parser.add_argument("--central-ca", default=None,
                        help="Certificado de Central para validar el canal TLS (por defecto $WM_CENTRAL_CA o "
                             "WM_Central/certs/central_cert.pem)")
    parser.add_argument("--cred-file", default=None,
                        help="Fichero local donde se guarda la credencial (por defecto WM_WS/.credentials/<ID>.cred)")

    parsed = parser.parse_args()
    raw = parsed.args

    if len(raw) < 3:
        print("Uso: python WM_WS_M.py <puerto_engine> <central_host:puerto> <ID_WS> [--loc UBICACION] [--registry URL] [--registry-ca CERT] [--central-ca CERT]")
        print("Ejemplo: python WM_WS_M.py 6001 localhost:5000 WS-01 --loc 'River Park' --registry https://localhost:5500")
        sys.exit(1)

    try:
        from common import parse_host_port_pair
        engine_port = int(raw[0])
        c_host, c_port, next_idx = parse_host_port_pair(raw, 1)
        if next_idx >= len(raw):
            raise ValueError("Falta el identificador de la estación (ej: WS-01)")
        central_addr = f"{c_host}:{c_port}"
        ws_id = raw[next_idx]
    except Exception as e:
        print(f"Error parseando argumentos: {e}")
        sys.exit(1)

    monitor = WSMonitor(
        engine_port=engine_port,
        central_addr=central_addr,
        ws_id=ws_id,
        location=parsed.loc,
        registry_url=parsed.registry,
        registry_ca=parsed.registry_ca,
        cred_file=parsed.cred_file,
        central_ca=parsed.central_ca
    )

    t = threading.Thread(target=monitor.run_monitoring_loop, daemon=True)
    t.start()

    if sys.stdin.isatty():
        monitor.run_cli_menu()
    else:
        while True:
            time.sleep(1)


if __name__ == "__main__":
    main()
