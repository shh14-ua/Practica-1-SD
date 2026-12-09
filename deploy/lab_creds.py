#!/usr/bin/env python3
"""
Copia cifrada de las credenciales de las estaciones (ayudante de deploy/lab.sh; se ejecuta DENTRO de la
imagen wm_app). Permite cambiar de PC del laboratorio sin perder las credenciales que emitió WM_Registry:
sin la credencial vigente, Registry no permite renovar ni volver a registrar una WS ya registrada.

Credenciales en este PC:
  DATA/credentials/WS-NN.cred           las que usan los Monitores (contenedores wm_wsNN_m)
  DATA/credentials_reserva/WS-NN.cred   las de estaciones que no se arrancan en esta sesión: se conservan
                                        para la próxima copia y se activan solas al arrancar esa WS
  DATA/engine_state/WS-NN.json          último seq de órdenes aceptado por el Engine (no imprescindible)

Órdenes:
  backup  --data DIR --out FICHERO [--owner UID:GID] [REGISTRY] [--excluir-no-vigentes] [--sin-comprobar]
      Cifra TODAS las credenciales (activas y en reserva) y los estados de los Engines. Con REGISTRY comprueba
      antes que cada credencial es la vigente: una NO vigente (renovada después en otro PC) detiene la copia,
      para no guardar una versión antigua. Verifica la copia escrita (descifrado y contenido).
  verify  --file FICHERO [--data DIR] [REGISTRY]
      Descifra y valida la copia; lista las estaciones (nunca el contenido) y, con REGISTRY, si están vigentes.
  restore --file FICHERO --data DIR [--solo WS-01,WS-07] [--en-marcha WS-..] [--sustituir WS-..] [REGISTRY]
      Restaura sin sustituir NUNCA una credencial vigente por una anterior: si la de este PC es distinta, se
      pregunta a WM_Registry cuál es la vigente. Si no se puede saber, se detiene sin escribir nada.
      Con --solo, las demás estaciones de la copia quedan en reserva.
  status  --data DIR --ws WS-01,WS-02 [--activar-reserva] [REGISTRY]
      Para deploy/lab.sh antes de arrancar: una línea "WS-NN ESTADO" por estación (OK, ACTIVADA, RESERVA,
      FALTA_REGISTRADA, FALTA_LIBRE o FALTA_DESCONOCIDO). Con REGISTRY comprueba además la vigencia real de
      las credenciales presentes: OK, NO_VIGENTE, LIBRE, INACTIVA o SIN_COMPROBAR (Registry no accesible).

  recover --data DIR --ws WS-01,.. --holder EQUIPO REGISTRY [--api URL_API_CENTRAL] [--transferir] [--todas]
      Recupera desde ESTE equipo la identidad de estaciones YA registradas con la frase de recuperación del
      equipo (PCs del laboratorio que se borran al apagarse): WM_Registry emite credenciales nuevas e
      invalida las anteriores. No toca las que ya tienen aquí su credencial vigente ni las no registradas
      (esas las registra el Monitor al arrancar). Si una identidad parece activa en otro equipo (Monitor
      conectado según API_Central o token vigente emitido a otro equipo) pide confirmar la TRANSFERENCIA
      (sin terminal, solo con --transferir); al transferir, el Monitor antiguo queda sin servicio.
      Con --todas recupera las registradas de la lista aunque tengan aquí credencial vigente (no recomendado).
  recovery-status REGISTRY            ENABLED / DISABLED (recuperación por frase configurada en WM_Registry)

  REGISTRY = --registry https://HOST:PUERTO --ca CERT.pem   (consultas de solo lectura: GET /api/stations y
             POST /api/verify, por HTTPS con el certificado fijado; no modifican nada en Registry)

Contraseña: se pide por el terminal (sin eco) o, sin terminal, se lee de la primera línea de la entrada
estándar. Nunca se acepta como argumento ni se escribe en pantalla o en logs.
Cifrado autenticado: clave derivada con scrypt (sal aleatoria) y Fernet (AES-128-CBC + HMAC-SHA256).

Frase de recuperación (recover): igual que la contraseña, por el terminal sin eco o primera línea de la entrada
estándar; se envía solo a WM_Registry por HTTPS con el certificado fijado y nunca se guarda.

Códigos de salida: 0 correcto, 1 error, 2 contraseña/frase incorrecta o copia dañada, 3 conflicto (no se ha
podido determinar la credencial vigente, o identidades en uso cuya transferencia no se ha confirmado),
4 Registry no accesible, 5 cancelado por el usuario (Ctrl-C), 6 recuperación por frase no configurada en
WM_Registry, 7 demasiados intentos fallidos (espere y repita).
"""
import argparse
import base64
import getpass
import json
import os
import re
import ssl
import sys
import urllib.error
import urllib.request
from datetime import datetime

from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives.kdf.scrypt import Scrypt

MAGIC = b"WMCRED1\n"
SALT_LEN = 16
SCRYPT_N, SCRYPT_R, SCRYPT_P = 2 ** 15, 8, 1
MIN_PASSWORD = 10
FORMAT_VERSION = 2
ACTIVE, RESERVE, STATE = "credentials", "credentials_reserva", "engine_state"
# Nombres dentro de la copia: solo estos (evita rutas arbitrarias al restaurar una copia manipulada)
ALLOWED = re.compile(r"^(credentials/WS-\d{2}\.cred|engine_state/WS-\d{2}\.json)$")
WS_RE = re.compile(r"^WS-\d{2}$")
VIGENTE = ("VALID", "EXPIRED")  # EXPIRED: token caducado pero es la credencial vigente (se renueva sola)
REASON_TEXT = {
    "VALID": "vigente",
    "EXPIRED": "vigente (token caducado: el Monitor la renovará al arrancar)",
    "INVALID": "NO vigente (sustituida por una renovación posterior)",
    "NOT_REGISTERED": "estación no registrada en WM_Registry",
    "INACTIVE": "estación dada de baja en WM_Registry",
}


class CredsError(Exception):
    code = 1


class BadPassword(CredsError):
    code = 2


class Conflict(CredsError):
    code = 3


class RegistryUnavailable(CredsError):
    code = 4


class Cancelled(CredsError):
    code = 5


class RecoveryDisabled(CredsError):
    code = 6


class Throttled(CredsError):
    code = 7


def say(msg: str = ""):
    print(f"[creds] {msg}" if msg else "", flush=True)


# ------------------------------------------------------------------------------------------------
# Contraseña (terminal sin eco o entrada estándar; nunca argumentos)
# ------------------------------------------------------------------------------------------------
def read_password(confirm: bool) -> str:
    if sys.stdin.isatty():
        pwd = getpass.getpass("Contraseña de la copia: ")
        if confirm:
            if len(pwd) < MIN_PASSWORD:
                raise CredsError(f"la contraseña debe tener al menos {MIN_PASSWORD} caracteres")
            if getpass.getpass("Repita la contraseña: ") != pwd:
                raise CredsError("las contraseñas no coinciden")
    else:
        line = sys.stdin.readline()
        if not line:
            raise CredsError("no se recibió la contraseña")
        pwd = line.rstrip("\r\n")
        if confirm and len(pwd) < MIN_PASSWORD:
            raise CredsError(f"la contraseña debe tener al menos {MIN_PASSWORD} caracteres")
    if not pwd:
        raise CredsError("contraseña vacía")
    return pwd


# ------------------------------------------------------------------------------------------------
# Cifrado
# ------------------------------------------------------------------------------------------------
def _fernet(password: str, salt: bytes) -> Fernet:
    kdf = Scrypt(salt=salt, length=32, n=SCRYPT_N, r=SCRYPT_R, p=SCRYPT_P)
    return Fernet(base64.urlsafe_b64encode(kdf.derive(password.encode("utf-8"))))


def encrypt_bundle(files: dict, password: str) -> bytes:
    payload = {
        "version": FORMAT_VERSION,
        "created": datetime.now().isoformat(timespec="seconds"),
        "files": {name: base64.b64encode(data).decode("ascii") for name, data in sorted(files.items())},
    }
    salt = os.urandom(SALT_LEN)
    return MAGIC + salt + _fernet(password, salt).encrypt(json.dumps(payload).encode("utf-8"))


def decrypt_bundle(blob: bytes, password: str) -> dict:
    if not blob.startswith(MAGIC) or len(blob) <= len(MAGIC) + SALT_LEN:
        raise CredsError("el fichero no es una copia de credenciales de WaterManagement")
    salt = blob[len(MAGIC):len(MAGIC) + SALT_LEN]
    try:
        raw = _fernet(password, salt).decrypt(blob[len(MAGIC) + SALT_LEN:])
    except InvalidToken:
        raise BadPassword("contraseña incorrecta o copia dañada/alterada: no se ha modificado nada")
    try:
        payload = json.loads(raw)
        files = {name: base64.b64decode(data, validate=True) for name, data in payload["files"].items()}
    except (ValueError, KeyError, TypeError):
        raise CredsError("contenido de la copia no válido")
    validate_files(files)
    return {"created": payload.get("created", "?"), "files": files}


def validate_files(files: dict):
    for name, data in files.items():
        if not ALLOWED.match(name):
            raise CredsError(f"la copia contiene un nombre de fichero no permitido: {name!r}")
        if name.endswith(".cred"):
            text = data.decode("utf-8", "replace").strip()
            if not text or "\n" in text:
                raise CredsError(f"{name}: credencial vacía o con formato no válido")
        else:
            try:
                if not isinstance(json.loads(data), dict):
                    raise ValueError
            except ValueError:
                raise CredsError(f"{name}: estado del Engine con formato no válido")


# ------------------------------------------------------------------------------------------------
# Consultas de solo lectura a WM_Registry (HTTPS con el certificado fijado de data/certs)
# ------------------------------------------------------------------------------------------------
class Registry:
    def __init__(self, url: str, ca: str, timeout: float = 8.0):
        self.url = url.rstrip("/")
        self.timeout = timeout
        try:
            self.ctx = ssl.create_default_context(cafile=ca)
        except (OSError, ssl.SSLError) as exc:
            raise RegistryUnavailable(f"no se puede usar el certificado de WM_Registry {ca} ({type(exc).__name__})")
        self._cache = {}

    def _call(self, method: str, path: str, body=None) -> dict:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(self.url + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, context=self.ctx, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raise RegistryUnavailable(f"WM_Registry respondió HTTP {exc.code} en {path}")
        except (urllib.error.URLError, OSError, ValueError, ssl.SSLError) as exc:
            reason = getattr(exc, "reason", exc)
            detail = reason if isinstance(reason, str) else type(reason).__name__
            raise RegistryUnavailable(f"WM_Registry no accesible en {self.url} ({detail})")

    def call_raw(self, method: str, path: str, body=None) -> tuple:
        """(código HTTP, JSON) sin convertir los errores HTTP en excepción (sí los de red)."""
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(self.url + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, context=self.ctx, timeout=self.timeout) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8") or "{}")
        except urllib.error.HTTPError as exc:
            try:
                return exc.code, json.loads(exc.read().decode("utf-8") or "{}")
            except ValueError:
                return exc.code, {}
        except (urllib.error.URLError, OSError, ValueError, ssl.SSLError) as exc:
            reason = getattr(exc, "reason", exc)
            detail = reason if isinstance(reason, str) else type(reason).__name__
            raise RegistryUnavailable(f"WM_Registry no accesible en {self.url} ({detail})")

    def registered(self) -> set:
        stations = self._call("GET", "/api/stations").get("stations") or []
        return {str(s.get("id", "")).upper() for s in stations
                if str(s.get("status", "ACTIVE")).upper() == "ACTIVE"}

    def check(self, ws: str, credential: bytes) -> str:
        """VALID, EXPIRED, INVALID, NOT_REGISTERED o INACTIVE (POST /api/verify: no modifica nada)."""
        key = (ws, credential)
        if not credential.strip():
            return "INVALID"  # fichero vacío (p. ej. escritura interrumpida): no sirve para autenticarse
        if key not in self._cache:
            res = self._call("POST", "/api/verify",
                             {"id": ws, "credential": credential.decode("utf-8", "replace").strip()})
            self._cache[key] = str(res.get("reason") or ("VALID" if res.get("valid") else "INVALID")).upper()
        return self._cache[key]


def make_registry(args):
    if getattr(args, "registry", "") and getattr(args, "ca", ""):
        return Registry(args.registry, args.ca)
    return None


# ------------------------------------------------------------------------------------------------
# Ficheros
# ------------------------------------------------------------------------------------------------
def _read(path):
    with open(path, "rb") as f:
        return f.read()


def local_creds(data_dir: str) -> dict:
    """{WS: (bytes, carpeta)}; si una WS está en ambas carpetas, manda la activa."""
    out = {}
    for sub in (RESERVE, ACTIVE):
        d = os.path.join(data_dir, sub)
        if os.path.isdir(d):
            for fname in sorted(os.listdir(d)):
                ws = fname[:-5] if fname.endswith(".cred") else ""
                if WS_RE.match(ws) and os.path.isfile(os.path.join(d, fname)):
                    out[ws] = (_read(os.path.join(d, fname)), sub)
    return out


def local_states(data_dir: str) -> dict:
    out, d = {}, os.path.join(data_dir, STATE)
    if os.path.isdir(d):
        for fname in sorted(os.listdir(d)):
            if re.match(r"^WS-\d{2}\.json$", fname):
                out[fname[:-5]] = _read(os.path.join(d, fname))
    return out


def bundle_creds(files: dict) -> dict:
    return {os.path.basename(n)[:-5]: data for n, data in files.items() if n.endswith(".cred")}


def bundle_states(files: dict) -> dict:
    return {os.path.basename(n)[:-5]: data for n, data in files.items() if n.endswith(".json")}


def write_private(path: str, data: bytes, owner=None):
    """Escritura atómica con permisos 0600 (nunca existe un instante con otros permisos)."""
    os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
    tmp = f"{path}.tmp-{os.getpid()}"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o600)
        if owner:
            os.chown(tmp, owner[0], owner[1])
        os.replace(tmp, path)
    except BaseException:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


def parse_ws_list(text: str) -> list:
    out = []
    for item in (text or "").replace(" ", ",").split(","):
        item = item.strip().upper()
        if not item:
            continue
        m = re.match(r"^WS-?(\d{1,2})$", item)
        if not m or not 1 <= int(m.group(1)) <= 99:
            raise CredsError(f"identificador de estación no válido: {item!r} (ejemplo: WS-01,WS-07)")
        out.append(f"WS-{int(m.group(1)):02d}")
    return sorted(set(out))


def ws_summary(ids) -> str:
    ids = sorted(ids)
    return f"{len(ids)} ({', '.join(ids)})" if ids else "0"


# ------------------------------------------------------------------------------------------------
# backup
# ------------------------------------------------------------------------------------------------
def cmd_backup(args):
    creds = local_creds(args.data)
    if not creds:
        raise CredsError(f"no hay credenciales en {os.path.join(args.data, ACTIVE)} ni en la reserva: "
                         f"no se crea la copia")
    if os.path.exists(args.out):
        raise CredsError(f"ya existe {args.out}: no se sobrescribe")
    include, excluded, stale = {}, [], []
    if args.sin_comprobar:
        say("AVISO: no se comprueba en WM_Registry que las credenciales sean las vigentes (--sin-comprobar).")
        include = {ws: data for ws, (data, _) in creds.items()}
    else:
        reg = make_registry(args)
        if reg is None:
            raise CredsError("falta la dirección de WM_Registry para comprobar las credenciales")
        say("Comprobando en WM_Registry (solo lectura) que cada credencial es la vigente...")
        for ws, (data, sub) in sorted(creds.items()):
            reason = reg.check(ws, data)
            where = "" if sub == ACTIVE else " [en reserva]"
            print(f"    {ws}{where}: {REASON_TEXT.get(reason, reason)}", flush=True)
            if reason in VIGENTE:
                include[ws] = data
            elif reason == "INVALID":
                stale.append(ws)
            else:
                excluded.append(ws)
        if stale and not args.excluir_no_vigentes:
            raise Conflict(
                f"las credenciales de {', '.join(stale)} de este PC NO son las vigentes: se renovaron después "
                f"en otro PC. No se crea la copia para no guardar versiones antiguas.\n"
                f"  1) Restaure aquí la copia más reciente (la que se creó en ese otro PC):\n"
                f"       ./deploy/lab.sh creds restore <copia_más_reciente.wmcred>\n"
                f"     y repita la copia. La restauración solo sustituye las credenciales que no son vigentes.\n"
                f"  2) Si esa copia ya no existe: ./deploy/lab.sh creds backup --excluir-no-vigentes (sin esas\n"
                f"     WS; volver a usarlas exigirá la baja administrativa en WM_Registry, siempre manual).")
        if excluded:
            say(f"No se incluyen (no registradas o dadas de baja: se registrarán de nuevo al arrancarlas): "
                f"{', '.join(excluded)}")
        if stale:
            say(f"No se incluyen las credenciales NO vigentes de {', '.join(stale)} (--excluir-no-vigentes).")
    if not include:
        raise CredsError("no hay ninguna credencial que guardar: no se crea la copia")
    files = {f"{ACTIVE}/{ws}.cred": data for ws, data in include.items()}
    files.update({f"{STATE}/{ws}.json": data for ws, data in local_states(args.data).items()})
    say(f"Se van a cifrar {ws_summary(include)} credenciales y {len(files) - len(include)} estados de Engine.")
    password = read_password(confirm=True)
    owner = tuple(int(x) for x in args.owner.split(":")) if args.owner else None
    write_private(args.out, encrypt_bundle(files, password), owner)
    with open(args.out, "rb") as f:  # la copia escrita se descifra y contiene exactamente lo copiado
        if decrypt_bundle(f.read(), password)["files"] != files:
            os.remove(args.out)
            raise CredsError("la copia escrita no coincide con los ficheros originales: se ha eliminado")
    say("Copia cifrada creada y verificada (descifrada con la contraseña y comparada con los originales).")
    return 0


# ------------------------------------------------------------------------------------------------
# verify
# ------------------------------------------------------------------------------------------------
def cmd_verify(args):
    with open(args.file, "rb") as f:
        bundle = decrypt_bundle(f.read(), read_password(confirm=False))
    creds, states = bundle_creds(bundle["files"]), bundle_states(bundle["files"])
    say(f"Copia válida (creada {bundle['created']}): {ws_summary(creds)} credenciales y "
        f"{len(states)} estados de Engine.")
    local = local_creds(args.data) if args.data and os.path.isdir(args.data) else {}
    reg = make_registry(args)
    for ws in sorted(creds):
        parts = []
        if args.data:
            cur = local.get(ws)
            parts.append("no está en este PC" if cur is None else
                         ("igual a la de este PC" if cur[0] == creds[ws] else "DISTINTA de la de este PC"))
        if reg:
            try:
                parts.append(REASON_TEXT.get(reg.check(ws, creds[ws]), "?"))
            except RegistryUnavailable as exc:
                say(f"AVISO: {exc}; no se comprueba la vigencia.")
                reg = None
        print(f"    {ws}: {'; '.join(parts) or 'correcta'}", flush=True)
    return 0


# ------------------------------------------------------------------------------------------------
# restore
# ------------------------------------------------------------------------------------------------
def plan_restore(bundle: dict, data_dir: str, solo, reg, sustituir) -> tuple:
    """Decide qué hacer con cada WS sin escribir nada. Devuelve (acciones, conflictos).
    Acción: (ws, tipo, carpeta destino, explicación); tipo = write | replace | move | same | keep."""
    creds, local = bundle_creds(bundle["files"]), local_creds(data_dir)
    actions, conflicts = [], []
    for ws in sorted(creds):
        b, cur = creds[ws], local.get(ws)
        cur_sub = cur[1] if cur else None
        target = ACTIVE if (solo is None or ws in solo or cur_sub == ACTIVE) else RESERVE
        in_target = "" if target == ACTIVE else " (en reserva)"
        if cur is None:
            actions.append((ws, "write", target, "restaurada" + in_target))
        elif cur[0] == b:
            if target != cur_sub:
                actions.append((ws, "move", target, "activada (estaba en reserva)"))
            else:
                actions.append((ws, "same", target, "ya era igual" + in_target))
        elif not cur[0].strip():
            actions.append((ws, "replace", target, "sustituida: el fichero de este PC estaba vacío (se conserva .prev)"))
        elif ws in sustituir:
            actions.append((ws, "replace", target, "sustituida por indicación (--sustituir); la anterior se "
                                                   "conserva como .prev"))
        elif reg is None:
            conflicts.append((ws, "no se puede consultar a WM_Registry cuál de las dos es la vigente"))
        else:
            rb, rl = reg.check(ws, b), reg.check(ws, cur[0])
            keep = "keep" if target == cur_sub else "move"
            if rb in VIGENTE and rl not in VIGENTE:
                actions.append((ws, "replace", target, "sustituida: la de este PC ya no era la vigente "
                                                       "(se conserva como .prev)"))
            elif rl in VIGENTE and rb not in VIGENTE:
                actions.append((ws, keep, target, "se conserva la de este PC: la de la copia es ANTERIOR"))
            elif rb == rl and rb in ("NOT_REGISTERED", "INACTIVE"):
                actions.append((ws, keep, target, "no registrada en WM_Registry: se registrará de nuevo al "
                                                  "arrancarla"))
            else:
                conflicts.append((ws, f"ninguna es la vigente (copia: {REASON_TEXT.get(rb, rb)}; "
                                      f"este PC: {REASON_TEXT.get(rl, rl)})"))
    return actions, conflicts


def cmd_restore(args):
    with open(args.file, "rb") as f:
        bundle = decrypt_bundle(f.read(), read_password(confirm=False))
    creds = bundle_creds(bundle["files"])
    say(f"Copia válida (creada {bundle['created']}): {ws_summary(creds)} credenciales.")
    solo = set(parse_ws_list(args.solo)) if args.solo else None
    if solo and solo - set(creds):
        say(f"La copia no contiene {', '.join(sorted(solo - set(creds)))}: si no están registradas en "
            f"WM_Registry, se registrarán al arrancarlas.")
    running, sustituir = set(parse_ws_list(args.en_marcha)), set(parse_ws_list(args.sustituir))
    reg = make_registry(args)
    try:
        actions, conflicts = plan_restore(bundle, args.data, solo, reg, sustituir)
    except RegistryUnavailable as exc:
        say(f"AVISO: {exc}.")
        actions, conflicts = plan_restore(bundle, args.data, solo, None, sustituir)
    if conflicts:
        lines = "\n".join(f"    {ws}: {why}" for ws, why in conflicts)
        no_reg = any("no se puede consultar" in why for _, why in conflicts)
        raise Conflict(
            "no se ha restaurado nada: en este PC hay credenciales DISTINTAS de las de la copia y no se puede "
            f"determinar cuál es la vigente:\n{lines}\n"
            + ("  - Compruebe la conexión con WM_Registry (./deploy/lab.sh check pc2) y repita.\n" if no_reg else
               "  - Use la copia MÁS RECIENTE (la última creada con 'creds backup' tras usar esas WS).\n")
            + "  - Si está segura de que la copia es la buena, repita añadiendo --sustituir "
            + ",".join(ws for ws, _ in conflicts) + " (la de este PC se conserva como .prev-FECHA).\n"
            "  - Si ninguna es la vigente, solo lo resuelve la baja administrativa en WM_Registry (manual).")
    busy = sorted(ws for ws, kind, target, _ in actions
                  if ws in running and target == ACTIVE and kind in ("write", "replace", "move"))
    if busy:
        raise CredsError(f"los Monitores de {', '.join(busy)} están en marcha: deténgalos "
                         f"(./deploy/lab.sh pc2 stop {' '.join(w.lower().replace('-', '') + '-m' for w in busy)})"
                         f" y repita")
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    local = local_creds(args.data)
    for ws, kind, target, note in actions:
        dest = os.path.join(args.data, target, f"{ws}.cred")
        src = os.path.join(args.data, local[ws][1], f"{ws}.cred") if ws in local else None
        if kind == "replace":
            os.replace(src, f"{src}.prev-{stamp}")
            write_private(dest, creds[ws])
        elif kind == "write":
            write_private(dest, creds[ws])
        elif kind == "move":
            write_private(dest, local[ws][0])
            os.remove(src)
        os.chmod(dest, 0o600)
        print(f"    {ws}: {note}", flush=True)
    states, current_states = bundle_states(bundle["files"]), local_states(args.data)
    restored_states = [ws for ws in states if ws not in current_states]
    for ws in restored_states:  # el estado del Engine solo se restaura si no existe (nunca se sustituye)
        write_private(os.path.join(args.data, STATE, f"{ws}.json"), states[ws])
    now = local_creds(args.data)
    active = [ws for ws, (_, sub) in now.items() if sub == ACTIVE]
    reserve = [ws for ws, (_, sub) in now.items() if sub == RESERVE]
    say(f"Credenciales activas en este PC: {ws_summary(active)}"
        + (f"; en reserva: {ws_summary(reserve)}" if reserve else "")
        + f". Estados de Engine restaurados: {len(restored_states)}.")
    return 0


# ------------------------------------------------------------------------------------------------
# status (antes de arrancar estaciones)
# ------------------------------------------------------------------------------------------------
STATUS_OF_REASON = {"VALID": "OK", "EXPIRED": "OK", "INVALID": "NO_VIGENTE",
                    "NOT_REGISTERED": "LIBRE", "INACTIVE": "INACTIVA"}


def cmd_status(args):
    """Una línea "WS-NN ESTADO" por estación. Sin REGISTRY (compatibilidad) solo mira los ficheros:
    OK | RESERVA | ACTIVADA | FALTA_*. Con REGISTRY comprueba además la vigencia real de cada credencial
    local (POST /api/verify, solo lectura):
      OK           vigente (o caducada pero vigente: el Monitor la renueva al autenticarse)
      NO_VIGENTE   ya no es la vigente (p. ej. renovada después en otro PC): la WS no podrá autenticarse
      LIBRE        la estación no está registrada: el Monitor la registrará al arrancar
      INACTIVA     la estación figura inactiva en WM_Registry
      SIN_COMPROBAR  hay credencial, pero WM_Registry no responde (no se sabe si es vigente)
    Una credencial en reserva NO_VIGENTE o INACTIVA no se activa (se queda en la reserva)."""
    local = local_creds(args.data)
    registered, reg = None, make_registry(args)

    def validity(ws, cred):
        nonlocal reg
        if reg is None:  # sin REGISTRY: None (compatibilidad); Registry caído durante la consulta: UNAVAILABLE
            return "UNAVAILABLE" if checked else None
        try:
            return reg.check(ws, cred)
        except RegistryUnavailable:
            reg = None  # no se insiste con cada estación: el resto queda SIN_COMPROBAR
            return "UNAVAILABLE"

    checked = reg is not None
    for ws in parse_ws_list(args.ws):
        cur = local.get(ws)
        if cur:
            reason = validity(ws, cur[0]) if checked else None
            state = "OK" if reason is None else STATUS_OF_REASON.get(reason, "SIN_COMPROBAR")
            if cur[1] == RESERVE:
                if not args.activar_reserva:
                    state = "RESERVA"
                elif state in ("NO_VIGENTE", "INACTIVA"):
                    pass  # no se activa una credencial que no puede autenticarse
                else:
                    write_private(os.path.join(args.data, ACTIVE, f"{ws}.cred"), cur[0])
                    os.remove(os.path.join(args.data, RESERVE, f"{ws}.cred"))
                    state = "ACTIVADA"
        else:
            if registered is None and reg is not None:
                try:
                    registered = reg.registered()
                except RegistryUnavailable:
                    reg = None
            state = ("FALTA_DESCONOCIDO" if registered is None else
                     "FALTA_REGISTRADA" if ws in registered else "FALTA_LIBRE")
        print(f"{ws} {state}", flush=True)
    return 0


# ------------------------------------------------------------------------------------------------
# recover (frase de recuperación del equipo)
# ------------------------------------------------------------------------------------------------
def read_passphrase() -> str:
    if sys.stdin.isatty():
        phrase = getpass.getpass("Frase de recuperación del equipo (no se mostrará): ")
    else:
        line = sys.stdin.readline()
        if not line:
            raise CredsError("no se recibió la frase de recuperación")
        phrase = line.rstrip("\r\n")
    if not phrase:
        raise CredsError("frase vacía")
    return phrase


def ask_yes(question: str) -> bool:
    if not sys.stdin.isatty():
        return False
    return input(question).strip().lower() in ("s", "si", "sí", "y", "yes")


def central_stations(api_url: str) -> dict:
    """{WS: vista de API_Central} (solo lectura); {} si no se puede saber."""
    if not api_url:
        return {}
    try:
        with urllib.request.urlopen(api_url.rstrip("/") + "/api/stations", timeout=6) as r:
            return {str(s.get("id", "")).upper(): s
                    for s in json.loads(r.read().decode("utf-8")) if isinstance(s, dict)}
    except Exception:
        return {}


def watering_now(view: dict) -> bool:
    """La WS tiene un riego en curso o una orden de inicio pendiente según API_Central."""
    return bool(view.get("transaction_id") or view.get("pending_start"))


RECOVER_TEXT = {
    "RECOVERED": "RECUPERADA (credencial nueva; la anterior queda invalidada)",
    "TRANSFERRED": "TRANSFERIDA a este equipo (el Monitor del otro equipo queda sin servicio)",
    "IN_USE": "EN USO en otro equipo: no se ha transferido",
    "WATERING": "REGANDO en otro equipo: no se transfiere hasta que termine el riego (repita después)",
    "NOT_REGISTERED": "no registrada (el Monitor la registrará al arrancar)",
    "INACTIVE": "INACTIVA en WM_Registry",
}


def cmd_recovery_status(args):
    reg = make_registry(args)
    if reg is None:
        raise CredsError("faltan --registry y --ca")
    code, res = reg.call_raw("GET", "/api/recovery")
    print("ENABLED" if code == 200 and res.get("enabled") else "DISABLED", flush=True)
    return 0


def cmd_recover(args):
    reg = make_registry(args)
    if reg is None:
        raise CredsError("faltan --registry y --ca (certificado fijado de WM_Registry: ./deploy/lab.sh setup pc2)")
    wanted = parse_ws_list(args.ws)
    code, st = reg.call_raw("GET", "/api/recovery")
    if code == 404:
        raise RecoveryDisabled("WM_Registry no admite recuperación por frase (versión anterior en AWS)")
    if not st.get("enabled"):
        raise RecoveryDisabled("la recuperación por frase no está configurada en WM_Registry "
                               "(el administrador la establece una vez: README, 'Frase de recuperación')")
    registered = reg.registered()
    local = local_creds(args.data)
    todo, lines = [], {}
    for ws in wanted:
        if ws not in registered:
            lines[ws] = "NO_REGISTRADA"
            continue
        cur = local.get(ws)
        if cur and cur[1] == ACTIVE and not args.todas and reg.check(ws, cur[0]) in VIGENTE:
            lines[ws] = "YA_VIGENTE"
            continue
        todo.append(ws)
    if not todo:
        _recover_summary(wanted, lines, args.machine)
        say("No hay estaciones que recuperar.")
        return 0

    say(f"Estaciones a recuperar con la frase del equipo: {ws_summary(todo)}")
    views = central_stations(args.api)
    active_elsewhere = [ws for ws in todo if views.get(ws, {}).get("monitor_connected")]
    state = {"phrase": None}

    def attempt(ids, transfer_ids):
        """Llama a /api/recover pidiendo la frase (hasta 3 intentos en un terminal)."""
        for i in range(3):
            if state["phrase"] is None:
                state["phrase"] = read_passphrase()
            res = _recover_call(reg, ids, state["phrase"], args.holder, transfer_ids)
            if res is not None:
                return res
            state["phrase"] = None
            if not sys.stdin.isatty() or i == 2:
                raise BadPassword("frase de recuperación incorrecta")
            say("Frase incorrecta. Inténtelo de nuevo.")
        return []

    results = attempt([ws for ws in todo if ws not in active_elsewhere], [])
    in_use = active_elsewhere + [r["id"] for r in results if r["result"] == "IN_USE"]
    done = {r["id"]: r for r in results if r["result"] != "IN_USE"}
    if in_use:
        in_use = sorted(set(in_use))
        say(f"ATENCIÓN: identidad posiblemente ACTIVA en otro equipo: {', '.join(in_use)} (Monitor conectado a "
            f"Central o token vigente emitido a otro equipo). Transferirla aquí desconecta ese Monitor, que "
            f"dejará de prestar servicio.")
        # Un riego en curso no se interrumpe: esas WS no se transfieren (ni con --transferir) hasta que termine
        busy = [ws for ws in in_use if views.get(ws, {}).get("monitor_connected") and watering_now(views[ws])]
        for ws in busy:
            done[ws] = {"id": ws, "result": "WATERING"}
        in_use = [ws for ws in in_use if ws not in busy]
        if busy:
            say(f"Con riego en curso (no se transfieren hasta que termine): {', '.join(busy)}")
        if in_use and (args.transferir or ask_yes("[creds] ¿Transferir esas estaciones a ESTE equipo? [s/N] ")):
            for r in attempt(in_use, in_use):
                done[r["id"]] = r
        else:
            for ws in in_use:
                done[ws] = {"id": ws, "result": "IN_USE"}
    state["phrase"] = None
    rc = 0
    for ws in todo:
        r = done.get(ws, {"result": "IN_USE"})
        if r["result"] in ("RECOVERED", "TRANSFERRED") and r.get("credential"):
            write_private(os.path.join(args.data, ACTIVE, f"{ws}.cred"), r["credential"].encode("utf-8"))
            try:
                os.remove(os.path.join(args.data, RESERVE, f"{ws}.cred"))
            except OSError:
                pass
            lines[ws] = "RECUPERADA" if r["result"] == "RECOVERED" else "TRANSFERIDA"
        else:
            lines[ws] = {"IN_USE": "EN_USO", "WATERING": "REGANDO", "NOT_REGISTERED": "NO_REGISTRADA",
                         "INACTIVE": "INACTIVA"}.get(r["result"], "ERROR")
            if r["result"] in ("IN_USE", "WATERING"):
                rc = Conflict.code
        say(f"  {ws}: {RECOVER_TEXT.get(r['result'], r['result'])}")
    _recover_summary(wanted, lines, args.machine)
    return rc


def _recover_summary(wanted, lines, machine: bool):
    if machine:  # una línea "WS-NN ESTADO" por estación (pruebas / scripts)
        for ws in wanted:
            print(f"{ws} {lines[ws]}", flush=True)
        return
    vig = [ws for ws in wanted if lines[ws] == "YA_VIGENTE"]
    if vig:
        say(f"Ya tenían aquí su credencial vigente (no se tocan): {ws_summary(vig)}")
    reg = [ws for ws in wanted if lines[ws] == "NO_REGISTRADA"]
    if reg and len(reg) < len(wanted):
        say(f"No registradas (el Monitor las registrará al arrancar): {len(reg)}")


def _recover_call(reg, ids, phrase, holder, transfer_ids):
    """Resultados por estación, o None si la frase es incorrecta. Lanza en los demás errores."""
    if not ids:
        return []
    code, res = reg.call_raw("POST", "/api/recover", {"ids": ids, "passphrase": phrase, "holder": holder,
                                                     "transfer_ids": transfer_ids})
    if code == 200:
        return res.get("results") or []
    if code == 401:
        return None
    if code == 429:
        raise Throttled(f"demasiados intentos fallidos: espere {res.get('retry_after', 900)} s y repita")
    if code == 503:
        raise RecoveryDisabled(res.get("message") or "recuperación por frase no configurada en WM_Registry")
    raise CredsError(f"WM_Registry respondió HTTP {code} a la recuperación ({res.get('message', '')})")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Copia cifrada de credenciales de las WS (deploy/lab.sh creds)")
    sub = p.add_subparsers(dest="cmd", required=True)

    def registry_opts(sp):
        sp.add_argument("--registry", default="", help="https://HOST:PUERTO de WM_Registry (solo lectura)")
        sp.add_argument("--ca", default="", help="certificado fijado de WM_Registry")

    b = sub.add_parser("backup")
    b.add_argument("--data", required=True)
    b.add_argument("--out", required=True)
    b.add_argument("--owner", default="")
    b.add_argument("--excluir-no-vigentes", action="store_true")
    b.add_argument("--sin-comprobar", action="store_true")
    registry_opts(b)
    v = sub.add_parser("verify")
    v.add_argument("--file", required=True)
    v.add_argument("--data", default="")
    registry_opts(v)
    r = sub.add_parser("restore")
    r.add_argument("--file", required=True)
    r.add_argument("--data", required=True)
    r.add_argument("--solo", default="")
    r.add_argument("--en-marcha", default="")
    r.add_argument("--sustituir", default="")
    registry_opts(r)
    s = sub.add_parser("status")
    s.add_argument("--data", required=True)
    s.add_argument("--ws", required=True)
    s.add_argument("--activar-reserva", action="store_true")
    registry_opts(s)
    rc_ = sub.add_parser("recover")
    rc_.add_argument("--data", required=True)
    rc_.add_argument("--ws", required=True)
    rc_.add_argument("--holder", required=True)
    rc_.add_argument("--api", default="")
    rc_.add_argument("--transferir", action="store_true")
    rc_.add_argument("--todas", action="store_true")
    rc_.add_argument("--machine", action="store_true")
    registry_opts(rc_)
    rs = sub.add_parser("recovery-status")
    registry_opts(rs)
    args = p.parse_args(argv)
    try:
        return {"backup": cmd_backup, "verify": cmd_verify, "restore": cmd_restore,
                "status": cmd_status, "recover": cmd_recover,
                "recovery-status": cmd_recovery_status}[args.cmd](args)
    except CredsError as exc:
        say(f"ERROR: {exc}")
        return exc.code
    except OSError as exc:
        say(f"ERROR: {exc.strerror or exc} ({getattr(exc, 'filename', '') or ''})")
        return 1
    except (KeyboardInterrupt, EOFError):
        say("Cancelado: no se ha modificado nada.")
        return Cancelled.code


if __name__ == "__main__":
    sys.exit(main())
