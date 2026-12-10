#!/usr/bin/env bash
# ==============================================================================
# Despliegue automatizado de WaterManagement Release 2 en los PCs del laboratorio.
#
#   PC 1: WM_W (OpenWeather real) + operarios WM_FO   |   PC 2: estaciones WM_WS_M + WM_WS_E
#
# Uso:
#   ./deploy/lab.sh setup pc1 [--token]               Imagen y secretos de WM_W (--token: sustituye WM_WEATHER_TOKEN
#                                                     sin mostrarlo, con copia de seguridad del .env)
#   ./deploy/lab.sh setup pc2 [--ws N] [--replace-certs] [--transferir]
#        Imagen, certificados fijados y RECUPERACIÓN de las estaciones registradas con la frase de recuperación
#        del equipo (se pide sin eco; nunca se guarda). Sin --ws: todas las registradas (WS-01..WS-20).
#   ./deploy/lab.sh recover [--ws N | WS-01,WS-03] [--transferir]
#        Recupera en ESTE PC la identidad de estaciones ya registradas (credencial nueva; la anterior deja de
#        valer). Si una está activa en otro PC pide confirmar la TRANSFERENCIA (sin terminal: --transferir).
#   ./deploy/lab.sh check pc1|pc2                     Comprueba Central, Registry, API_Central y Kafka (los fallos
#        se clasifican: TIMEOUT = la red bloquea el puerto, RECHAZADA, DNS, TLS, CERTIFICADO...)
#   ./deploy/lab.sh pc1 up [--fo N] [--ws N]          WM_W + FO-01..FO-N; WM_W atiende WS-01..WS-N
#   ./deploy/lab.sh pc2 up [--ws N]                   WS-01..WS-N (un Monitor y un Engine por estación)
#        N de 1 a 20. Sin opciones: la última cantidad usada en ese PC (la primera vez, 2 FO y 2 WS).
#        Ampliar (p. ej. de 5 a 8) solo crea lo que falta: lo que ya está en marcha no se toca.
#        --dry-run: muestra el plan (IDs, contenedores, puertos, ubicaciones y ciudades) sin ejecutar nada.
#   ./deploy/lab.sh pc1|pc2 start|stop|restart [c..]  Uno o varios componentes (sin nombre: todos). start/restart
#        comprueban antes la red; restart wm-w recrea WM_W si su token no coincide con el de .env.
#        Con la recuperación por frase no hace falta ninguna copia al terminar: se apaga el PC y listo.
#   ./deploy/lab.sh pc1|pc2 status [c..]              Estado, autenticación/enlace y último error
#   ./deploy/lab.sh pc1|pc2 down [c..]                Elimina contenedores (NO borra data/: credenciales y estado)
#   ./deploy/lab.sh pc1|pc2 terminals [c..]           Pestañas con el menú de los componentes indicados
#   ./deploy/lab.sh pc1 cities [--reset]              Regenera las ciudades de WM_W (en caliente, sin reiniciar)
#   ./deploy/lab.sh logs <componente> [-n N] [-f]     Log de un componente
#   ./deploy/lab.sh attach <componente>               Menú del componente (salir sin pararlo: Ctrl-P Ctrl-Q)
#   ./deploy/lab.sh creds backup [DIR]               (Opcional, mecanismo anterior) Copia CIFRADA de las credenciales
#        de las WS para llevarla a otro PC. Exige los Monitores detenidos; pide una contraseña.
#   ./deploy/lab.sh creds restore FICHERO [--solo WS-01,WS-07]   Restaura la copia (nunca sustituye una
#        credencial vigente por una anterior). 'setup pc2' y 'pc2 up' la ofrecen solos si faltan credenciales.
#   ./deploy/lab.sh creds verify FICHERO              Comprueba la copia sin mostrar su contenido
#   ./deploy/lab.sh creds status [--ws N]             Credenciales VIGENTES, no vigentes y libres según WM_Registry
#        (consulta de solo lectura); ofrece restaurar. Una WS sin credencial vigente no se arranca.
#
# Componentes: PC 1 -> wm-w, fo01..fo20   PC 2 -> ws01-m, ws01-e ... ws20-m, ws20-e (ws05 = ws05-m y ws05-e)
# Configuración: deploy/lab.conf y deploy/estaciones.conf (sin secretos) y, opcionales y no versionados,
# deploy/lab.local.conf y deploy/estaciones.local.conf.
# Los componentes se lanzan con ./docker_run.sh (WM_CONTAINER_NAME => contenedor con nombre fijo).
# ==============================================================================
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT" || exit 1

say() { echo "[lab] $*"; }
die() { echo "[lab] ERROR: $*" >&2; exit 1; }

[ -f deploy/lab.conf ] || die "no se encuentra deploy/lab.conf"
# shellcheck source=lab.conf
. deploy/lab.conf
if [ -f deploy/lab.local.conf ]; then
  say "Usando además la configuración local deploy/lab.local.conf"
  # shellcheck disable=SC1091
  . deploy/lab.local.conf
fi
# Valores por defecto si un lab.local.conf antiguo no los define
: "${FO_COUNT_DEFAULT:=2}" "${WS_COUNT_DEFAULT:=2}" "${MAX_FO:=20}" "${MAX_WS:=20}"
: "${WS_PORT_BASE:=6000}" "${STARTUP_BATCH:=5}" "${STATIONS_FILE:=deploy/estaciones.conf}"
: "${WM_W_CITIES_FILE:=ciudades_despliegue.json}"
[ -f deploy/estaciones.local.conf ] && STATIONS_FILE="deploy/estaciones.local.conf"

IMAGE="${WM_IMAGE:-wm_app}"; export WM_IMAGE="$IMAGE"   # docker_run.sh usa la misma imagen
LAB_PREFIX="${WM_LAB_PREFIX:-wm}"                       # prefijo de los contenedores (wm_fo01, wm_ws01_m...)
CERT_DIR="$ROOT/data/certs"
# Cantidades usadas por última vez en este PC: en deploy/ (del usuario; data/ suele ser de root porque la
# crean los contenedores). Se sigue leyendo la ubicación antigua data/lab_state si existe.
STATE_DIR="${WM_LAB_STATE_DIR:-$ROOT/deploy/lab_state.local}"
LEGACY_STATE_DIR="$ROOT/data/lab_state"
DRY_RUN=0

# Listas fijas antiguas (FO_IDS / WS_IDS en deploy/lab.local.conf): se siguen respetando
LEGACY_FO=0; declare -p FO_IDS >/dev/null 2>&1 && LEGACY_FO=1
LEGACY_WS=0; declare -p WS_IDS >/dev/null 2>&1 && LEGACY_WS=1

# ------------------------------------------------------------------------------
# Utilidades
# ------------------------------------------------------------------------------
docker_ok() { docker info >/dev/null 2>&1; }
need_docker() {
  docker_ok || die "no se puede usar Docker (¿está arrancado? ¿su usuario pertenece al grupo docker?). Pruebe: sudo ./deploy/lab.sh $*"
}

ensure_image() {  # $1 = "build" para reconstruir siempre (código del commit descargado)
  if [ "${1:-}" = "build" ] || [ -z "$(docker images -q "$IMAGE" 2>/dev/null)" ]; then
    say "Construyendo la imagen Docker '$IMAGE' con el código actual..."
    docker build -q -t "$IMAGE" . >/dev/null || die "no se pudo construir la imagen $IMAGE"
    say "Imagen '$IMAGE' lista."
  fi
}

helper() {  # ejecuta deploy/lab_check.py dentro de la imagen (sin dependencias en el host)
  mkdir -p "$CERT_DIR" 2>/dev/null || true
  docker run --rm --network host -v "$ROOT/deploy:/deploy:ro" -v "$CERT_DIR:/certs" "$IMAGE" \
    python /deploy/lab_check.py "$@"
}

warn_local_changes() {  # avisa si una actualización de Git podría chocar con cambios locales
  if command -v git >/dev/null 2>&1 && git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    local f
    for f in deploy/lab.conf deploy/estaciones.conf; do
      if ! git diff --quiet -- "$f" 2>/dev/null; then
        say "AVISO: $f tiene cambios locales sin versionar. Para que 'git pull' no los sustituya ni falle,"
        say "       páselos a ${f%.conf}.local.conf y restaure el original (git checkout $f)."
      fi
    done
  fi
}

trim() { local s="$1"; s="${s#"${s%%[![:space:]]*}"}"; s="${s%"${s##*[![:space:]]}"}"; printf '%s' "$s"; }

# Identificadores: FO-07 <-> fo07, WS-05 <-> ws05 (componentes ws05-m / ws05-e)
fo_id()    { printf 'FO-%02d' "$1"; }
ws_id()    { printf 'WS-%02d' "$1"; }
short_of() { echo "$1" | tr 'A-Z' 'a-z' | tr -d '-'; }
id_of()    { local s; s="$(echo "$1" | tr 'a-z' 'A-Z')"; echo "${s:0:2}-${s:2}"; }
container_of() { echo "${LAB_PREFIX}_${1//-/_}"; }   # ws01-m -> wm_ws01_m

pc_of() {
  case "$1" in
    wm-w|fo[0-9][0-9]) echo pc1 ;;
    ws[0-9][0-9]-m|ws[0-9][0-9]-e) echo pc2 ;;
    *) return 1 ;;
  esac
}

state_of() { docker inspect -f '{{.State.Status}}' "$(container_of "$1")" 2>/dev/null || true; }

# Ubicación y ciudad de cada estación (deploy/estaciones.conf: 'WS-01 | Ubicación | Ciudad')
declare -A ST_LOC=() ST_CITY=()
load_stations() {
  local id loc city
  [ -f "$STATIONS_FILE" ] || die "no se encuentra $STATIONS_FILE"
  while IFS='|' read -r id loc city || [ -n "$id" ]; do
    id="$(trim "$id")"
    [ -z "$id" ] || [[ "$id" == \#* ]] && continue
    id="$(echo "$id" | tr 'a-z' 'A-Z')"
    ST_LOC["$id"]="$(trim "${loc:-}")"; ST_CITY["$id"]="$(trim "${city:-}")"
  done < "$STATIONS_FILE"
}

ws_loc() {
  local i
  if [ "$LEGACY_WS" = 1 ]; then
    for i in "${!WS_IDS[@]}"; do [ "${WS_IDS[$i]}" = "$1" ] && { echo "${WS_LOCS[$i]:-Parque Central}"; return 0; }; done
  fi
  echo "${ST_LOC[$1]:-}"
}

ws_port() {
  local i
  if [ "$LEGACY_WS" = 1 ]; then
    for i in "${!WS_IDS[@]}"; do [ "${WS_IDS[$i]}" = "$1" ] && { echo "${WS_PORTS[$i]}"; return 0; }; done
  fi
  echo $(( WS_PORT_BASE + 10#${1#WS-} ))
}

# Puertos locales ya ocupados. Se comprueba desde la red 'host' de Docker (la misma que usarán los
# Monitores; con Docker Desktop no es la del sistema). BUSY_PORTS se rellena antes de cada tanda.
BUSY_PORTS=""
refresh_busy_ports() { [ $# -gt 0 ] && BUSY_PORTS="$(helper busy-ports "$@" 2>/dev/null)"; return 0; }
port_busy() { grep -qx -- "$1" <<< "$BUSY_PORTS"; }

# Cantidades: opción > última usada en este PC (deploy/lab_state.local/<pc>.conf; antes data/lab_state)
# > valor por defecto
FO_N=""; WS_N=""
load_counts() {
  local pc="$1" fo="" ws="" k v f=""
  for f in "$STATE_DIR/$pc.conf" "$LEGACY_STATE_DIR/$pc.conf" ""; do
    [ -n "$f" ] && [ -r "$f" ] && break
  done
  if [ -n "$f" ]; then
    while IFS='=' read -r k v; do
      [[ "$v" =~ ^[0-9]+$ ]] || continue
      case "$k" in FO_N) fo="$v" ;; WS_N) ws="$v" ;; esac
    done < "$f"
  fi
  FO_N="${fo:-$FO_COUNT_DEFAULT}"; WS_N="${ws:-$WS_COUNT_DEFAULT}"
}
save_counts() {  # escritura atómica en una carpeta del usuario: nunca hace falta sudo
  local tmp
  if mkdir -p "$STATE_DIR" 2>/dev/null && tmp="$(mktemp "$STATE_DIR/.$1.XXXXXX" 2>/dev/null)" &&
     printf 'FO_N=%s\nWS_N=%s\n' "$FO_N" "$WS_N" > "$tmp" && mv -f "$tmp" "$STATE_DIR/$1.conf"; then
    return 0
  fi
  [ -n "${tmp:-}" ] && rm -f "$tmp"
  say "AVISO: no se pudo guardar el número de instancias en $STATE_DIR (compruebe que la carpeta es suya)."
  return 0
}

check_count() {  # $1 valor, $2 máximo, $3 opción
  [[ "$1" =~ ^[0-9]+$ ]] && [ $((10#$1)) -ge 1 ] && [ $((10#$1)) -le "$2" ] ||
    die "$3 debe ser un número entero de 1 a $2 (recibido: '$1')"
}

FO_LIST=(); WS_LIST=()
build_lists() {
  local i
  FO_LIST=(); WS_LIST=()
  if [ "$LEGACY_FO" = 1 ]; then FO_LIST=("${FO_IDS[@]}"); else
    for i in $(seq 1 "$FO_N"); do FO_LIST+=("$(fo_id "$i")"); done
  fi
  if [ "$LEGACY_WS" = 1 ]; then WS_LIST=("${WS_IDS[@]}"); else
    for i in $(seq 1 "$WS_N"); do WS_LIST+=("$(ws_id "$i")"); done
  fi
}

validate_ws_list() {  # cada estación debe tener ubicación y ciudad, y su puerto no puede repetirse
  local id missing=() ports p
  for id in "${WS_LIST[@]}"; do
    [ -n "$(ws_loc "$id")" ] || missing+=("$id")
  done
  [ ${#missing[@]} -eq 0 ] || die "faltan en $STATIONS_FILE: ${missing[*]}"
  ports="$(for id in "${WS_LIST[@]}"; do ws_port "$id"; done | sort | uniq -d)"
  [ -z "$ports" ] || die "puertos de Monitor repetidos: $ports (revise WS_PORTS en deploy/lab.local.conf)"
  for p in $(for id in "${WS_LIST[@]}"; do ws_port "$id"; done); do
    [[ "$p" =~ ^[0-9]+$ ]] && [ "$p" -ge 1024 ] && [ "$p" -le 65535 ] || die "puerto de Monitor no válido: $p"
  done
}

# Componentes existentes (contenedores con este prefijo creados por lab.sh), también los que exceden N
existing_components() {
  docker_ok || return 0
  docker ps -a --filter "label=wm.lab=1" --format '{{.Names}}' 2>/dev/null |
    sed -n "s/^${LAB_PREFIX}_//p" | tr '_' '-' | while read -r c; do
      [ "$(pc_of "$c" 2>/dev/null)" = "$1" ] && echo "$c"
    done
}

components_of() {  # orden de arranque: WM_W, operarios; por estación, Monitor y después Engine
  local id
  {
    case "$1" in
      pc1) for id in "${FO_LIST[@]}"; do short_of "$id"; done ;;
      pc2) for id in "${WS_LIST[@]}"; do echo "$(short_of "$id")-m"; echo "$(short_of "$id")-e"; done ;;
    esac
    existing_components "$1" | grep -v '^wm-w$'
  } | sort -u -V | { [ "$1" = pc1 ] && echo "wm-w"; cat; }
}

expand_components() {  # ws05 -> ws05-m ws05-e; valida que existen y pertenecen al PC
  local pc="$1" c n; shift
  for c in "$@"; do
    c="$(echo "$c" | tr 'A-Z' 'a-z')"
    case "$c" in
      ws[0-9][0-9]) expand_components "$pc" "$c-m" "$c-e"; continue ;;
      fo-[0-9][0-9]|ws-[0-9][0-9]*) c="${c/-/}" ;;
    esac
    [ "$(pc_of "$c" 2>/dev/null)" = "$pc" ] || die "'$c' no es un componente de $pc (ejemplos: $( [ "$pc" = pc1 ] && echo "wm-w fo01 fo07" || echo "ws01 ws05-m ws05-e"))"
    if [[ "$c" == fo* ]]; then
      n=$((10#${c:2:2})); [ "$n" -ge 1 ] && [ "$n" -le "$MAX_FO" ] || die "$c: los operarios van de fo01 a fo$(printf %02d "$MAX_FO")"
    elif [[ "$c" == ws* ]]; then
      n=$((10#${c:2:2})); [ "$n" -ge 1 ] && [ "$n" -le "$MAX_WS" ] || die "$c: las estaciones van de ws01 a ws$(printf %02d "$MAX_WS")"
    fi
    echo "$c"
  done
}

# ------------------------------------------------------------------------------
# Secretos (solo PC 1): nunca se imprimen ni se versionan
# ------------------------------------------------------------------------------
env_has() { [ -f .env ] && grep -qE "^$1=.+" .env; }

set_env_var() {  # $1 nombre, valor en la variable de entorno __VAL (no aparece en la línea de órdenes)
  local tmp
  tmp="$(mktemp .env.tmp.XXXXXX)"; chmod 600 "$tmp"
  if [ -f .env ]; then
    awk -v k="$1" 'BEGIN{done=0} $0 ~ "^"k"=" {print k"="ENVIRON["__VAL"]; done=1; next} {print} END{if(!done) print k"="ENVIRON["__VAL"]}' .env > "$tmp"
  else
    awk -v k="$1" 'BEGIN{print k"="ENVIRON["__VAL"]}' > "$tmp"
  fi
  mv "$tmp" .env; chmod 600 .env
}

ensure_weather_token() {
  if env_has WM_WEATHER_TOKEN; then
    say "WM_WEATHER_TOKEN: ya configurado en .env (no se muestra)."
    return 0
  fi
  local val="${WM_WEATHER_TOKEN:-}"
  if [ -z "$val" ]; then
    [ -t 0 ] || die "falta WM_WEATHER_TOKEN: ejecute 'setup pc1' en un terminal o defina la variable en el entorno."
    read -rsp "[lab] Token meteorológico WM_WEATHER_TOKEN (el mismo que en el .env de AWS; no se mostrará): " val; echo
  fi
  [ -n "$val" ] || die "el token no puede estar vacío."
  if [ -f .env ]; then
    local ans="${WM_LAB_YES:-}"
    if [ -z "$ans" ]; then
      [ -t 0 ] || die "existe .env sin WM_WEATHER_TOKEN; no se modifica sin confirmación (ejecute en un terminal)."
      read -rp "[lab] Existe un .env sin WM_WEATHER_TOKEN. ¿Añadirlo a ese .env (el resto no se toca)? [s/N] " ans
    fi
    [[ "$ans" =~ ^[sSyY] ]] || die "cancelado: .env no modificado."
  fi
  __VAL="$val" set_env_var WM_WEATHER_TOKEN
  say "WM_WEATHER_TOKEN guardado en .env (permisos 600, no versionado)."
}

# Huellas SHA-256 del token (nunca el valor): la del .env se calcula como la carga docker_run.sh
# (set -a; . ./.env), así que coincide con lo que recibirá un contenedor recién creado.
sha_stdin() { sha256sum | cut -c1-64; }
env_token_fp() {
  ( set -a; [ -f .env ] && . ./.env >/dev/null 2>&1; set +a
    printf '%s' "$(trim "${WM_WEATHER_TOKEN:-}")" ) | sha_stdin
}
container_token_fp() {  # $1 = contenedor; vacío si no existe
  docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$1" >/dev/null 2>&1 || return 0
  docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$1" 2>/dev/null |
    sed -n 's/^WM_WEATHER_TOKEN=//p' | head -1 | { IFS= read -r v || true; printf '%s' "$(trim "${v:-}")"; } | sha_stdin
}

backup_env() {  # copia privada del .env FUERA del repositorio (carpeta 700, fichero 600); imprime la ruta
  local dir="${WM_ENV_BACKUP_DIR:-$HOME/.wm_env_backups}" dest
  ( umask 077; mkdir -p "$dir" ) || return 1
  chmod 700 "$dir" 2>/dev/null || true
  dest="$dir/env-$(date +%Y%m%d-%H%M%S)"
  [ -e "$dest" ] && dest="$dest-$$"
  ( umask 077; cp -p .env "$dest" ) && chmod 600 "$dest" && echo "$dest"
}

update_weather_token() {  # setup pc1 --token: sustituye SOLO WM_WEATHER_TOKEN en .env (pedido sin eco, dos veces)
  local val="${WM_WEATHER_TOKEN_NEW:-}" again old_fp new_fp bak
  if [ -z "$val" ]; then
    [ -t 0 ] || die "setup pc1 --token necesita un terminal (el token se pide sin mostrarlo)."
    read -rsp "[lab] Nuevo WM_WEATHER_TOKEN (el mismo que usa Central en AWS; no se mostrará): " val; echo
    read -rsp "[lab] Repita el token: " again; echo
    [ "$val" = "$again" ] || die "los dos tokens no coinciden: .env no modificado."
  fi
  val="$(trim "$val")"
  [ -n "$val" ] || die "el token no puede estar vacío: .env no modificado."
  [[ "$val" =~ ^[^[:space:]\"\'\#]+$ ]] || die "el token no puede contener espacios, comillas ni '#': .env no modificado."
  old_fp="$(env_token_fp)"
  new_fp="$(printf '%s' "$val" | sha_stdin)"
  if [ "$old_fp" = "$new_fp" ] && env_has WM_WEATHER_TOKEN; then
    say "WM_WEATHER_TOKEN: es el mismo que ya había en .env (huella ${new_fp:0:12}); no se modifica."
    return 0
  fi
  if [ -f .env ]; then
    bak="$(backup_env)" || die "no se pudo hacer la copia de seguridad de .env: no se modifica."
    say "Copia de seguridad del .env anterior: $bak (permisos 600, fuera del repositorio)."
  fi
  __VAL="$val" set_env_var WM_WEATHER_TOKEN
  say "WM_WEATHER_TOKEN actualizado en .env (huella ${new_fp:0:12}; el valor no se muestra)."
  say "Compruebe que la huella coincide con la de Central (en AWS: sudo docker exec wm_central_r2 printenv WM_WEATHER_TOKEN | tr -d '\\n' | sha256sum)."
  if [ -n "$(state_of wm-w)" ]; then
    say "WM_W ya existe con el token anterior: './deploy/lab.sh pc1 restart wm-w' lo recreará con el nuevo (los FO no se tocan)."
  fi
}

ensure_openweather_key() {
  local f="WM_W/api_key.txt"
  if [ -f "$f" ] && grep -qvE '^\s*(#|$)' "$f"; then
    chmod 600 "$f" 2>/dev/null || true
    say "Clave de OpenWeather: ya presente en $f (no se muestra)."
    return 0
  fi
  if env_has OPENWEATHER_API_KEY; then
    say "Clave de OpenWeather: se usará OPENWEATHER_API_KEY de .env (no se muestra)."
    return 0
  fi
  local val="${OPENWEATHER_API_KEY:-}"
  if [ -z "$val" ]; then
    [ -t 0 ] || die "falta la clave de OpenWeather: ejecute 'setup pc1' en un terminal o cree $f."
    read -rsp "[lab] Clave (API key) de OpenWeather (no se mostrará): " val; echo
  fi
  [ -n "$val" ] || die "la clave no puede estar vacía."
  if [ -e "$f" ]; then
    die "$f existe pero está vacío; revíselo antes de sustituirlo."
  fi
  ( umask 077; printf '%s\n' "$val" > "$f" )
  chmod 600 "$f"
  say "Clave de OpenWeather guardada en $f (permisos 600, no versionado)."
}

# ------------------------------------------------------------------------------
# setup / check
# ------------------------------------------------------------------------------
cmd_setup() {
  local pc="${1:-}" replace="" new_token=0 a ws_n="" transfer=()
  [[ "$pc" =~ ^pc[12]$ ]] || die "uso: ./deploy/lab.sh setup pc1 [--token] | setup pc2 [--ws N] [--replace-certs] [--transferir]"
  shift
  while [ $# -gt 0 ]; do
    a="$1"
    case "$a" in
      --replace-certs) [ "$pc" = pc2 ] || die "--replace-certs solo se usa en pc2"; replace="--replace" ;;
      --token) [ "$pc" = pc1 ] || die "--token solo se usa en pc1 (WM_W)"; new_token=1 ;;
      --ws) [ "$pc" = pc2 ] || die "--ws en setup solo se usa en pc2"; [ $# -ge 2 ] || die "falta el número tras --ws"
            check_count "$2" "$MAX_WS" --ws; ws_n=$((10#$2)); shift ;;
      --transferir) [ "$pc" = pc2 ] || die "--transferir solo se usa en pc2"; transfer=(--transferir) ;;
      *) die "opción desconocida para 'setup $pc': $a" ;;
    esac
    shift
  done
  need_docker setup "$pc"
  warn_local_changes
  ensure_image build
  if [ "$pc" = "pc1" ]; then
    if [ "$new_token" = 1 ]; then update_weather_token; else ensure_weather_token; fi
    ensure_openweather_key
    [ -f "$STATIONS_FILE" ] || die "no existe $STATIONS_FILE"
    say "Ciudades de WM_W: se generan en WM_W/$WM_W_CITIES_FILE a partir de $STATIONS_FILE al arrancar."
    check_weather_token || say "Corrija el token con: ./deploy/lab.sh setup pc1 --token (no se arrancará WM_W con un token rechazado)."
  else
    say "Certificados públicos de AWS (descarga del propio servicio y verificación de la huella SHA-256):"
    local rc=0
    helper fetch-cert central_cert.pem "$CENTRAL_HOST" "$CENTRAL_TLS_PORT" "$CENTRAL_CERT_SHA256" /certs $replace || rc=$?
    helper fetch-cert registry_cert.pem "$CENTRAL_HOST" "$REGISTRY_PORT" "$REGISTRY_CERT_SHA256" /certs $replace || rc=$?
    [ "$rc" -eq 0 ] || die "certificados no preparados (ver mensajes anteriores)."
    if recovery_enabled; then
      say "Recuperación de las estaciones registradas con la frase de recuperación del equipo:"
      rc=0; creds_recover "$(seq -f 'WS-%02g' -s, 1 "${ws_n:-$MAX_WS}")" ${transfer[@]+"${transfer[@]}"} || rc=$?
      case "$rc" in
        0) ;;
        3) say "AVISO: hay estaciones en uso en otro PC que no se han transferido: no se arrancarán aquí." ;;
        *) die "recuperación no completada (ver mensajes anteriores). Repita: ./deploy/lab.sh setup pc2" ;;
      esac
    else
      say "WM_Registry no tiene configurada la recuperación por frase (o no responde): se usa el mecanismo anterior."
      local have
      have="$(creds_run ro "" status --data /data --ws "$(seq -f 'WS-%02g' -s, 1 "$MAX_WS")" 2>/dev/null | grep -cE ' (OK|RESERVA)$' || true)"
      if [ "${have:-0}" -eq 0 ]; then
        creds_offer_restore "Este PC no tiene credenciales de estaciones (cambio de PC)" || true
      else
        say "Credenciales de estaciones en este PC: $have."
      fi
    fi
  fi
  say "Preparación de $pc completada. Siguiente paso: ./deploy/lab.sh $pc up"
}

verify_certs() {
  helper verify-cert /certs/central_cert.pem "$CENTRAL_CERT_SHA256" "$CENTRAL_HOST" "$@" &&
  helper verify-cert /certs/registry_cert.pem "$REGISTRY_CERT_SHA256" "$CENTRAL_HOST" "$@"
}

cmd_check() {
  local pc="${1:-}"
  [[ "$pc" =~ ^pc[12]$ ]] || die "uso: ./deploy/lab.sh check pc1|pc2"
  need_docker check "$pc"
  warn_local_changes
  ensure_image
  run_checks "$pc" 1
}

# Comprobaciones previas al arranque. $2 = 1 para comprobar también los secretos de WM_W (pc1).
# Los fallos de red se clasifican (TIMEOUT, RECHAZADA, DNS, TLS, CERTIFICADO...) en deploy/lab_check.py.
NET_TIMEOUTS=0
net_check() {  # ejecuta una comprobación de red mostrando su salida y anotando si hubo [TIMEOUT]
  local out rc=0
  out="$(helper "$@" 2>&1)" || rc=$?
  [ -n "$out" ] && printf '%s\n' "$out"
  grep -q '\[TIMEOUT\]' <<< "$out" && NET_TIMEOUTS=$((NET_TIMEOUTS + 1))
  return $rc
}

helper_stdin() {  # como helper, pero con la entrada estándar conectada (secretos por stdin, nunca argumentos)
  docker run --rm -i --network host -v "$ROOT/deploy:/deploy:ro" "$IMAGE" python /deploy/lab_check.py "$@"
}

# Token de WM_W frente a Central sin efectos secundarios (GET /api/weather/auth). El token viaja por la
# entrada estándar del ayudante. 0 aceptado o no verificable de antemano (Central antigua); 1 rechazado/red.
check_weather_token() {
  local rc=0
  ( set -a; [ -f .env ] && . ./.env >/dev/null 2>&1; set +a; printf '%s\n' "$(trim "${WM_WEATHER_TOKEN:-}")" ) |
    helper_stdin check-weather-token "http://$CENTRAL_HOST:$API_PORT" || rc=$?
  [ "$rc" -eq 0 ] || [ "$rc" -eq 7 ]
}

run_checks() {
  local pc="$1" secrets="${2:-1}" fail=0
  NET_TIMEOUTS=0
  say "Comprobaciones de $pc:"
  if [ "$pc" = "pc2" ]; then
    verify_certs || fail=1
    if [ "$fail" -eq 0 ]; then
      net_check check-tls "$CENTRAL_HOST" "$CENTRAL_TLS_PORT" /certs/central_cert.pem || fail=1
      net_check check-https "https://$CENTRAL_HOST:$REGISTRY_PORT/api/stations" /certs/registry_cert.pem "$CENTRAL_HOST" || fail=1
    fi
  elif [ "$secrets" = 1 ]; then
    if env_has WM_WEATHER_TOKEN || [ -n "${WM_WEATHER_TOKEN:-}" ]; then echo "  WM_WEATHER_TOKEN: configurado"; else echo "  WM_WEATHER_TOKEN: FALTA (./deploy/lab.sh setup pc1)"; fail=1; fi
    if { [ -f WM_W/api_key.txt ] && grep -qvE '^\s*(#|$)' WM_W/api_key.txt; } || env_has OPENWEATHER_API_KEY || [ -n "${OPENWEATHER_API_KEY:-}" ]; then
      echo "  Clave de OpenWeather: configurada"; else echo "  Clave de OpenWeather: FALTA (./deploy/lab.sh setup pc1)"; fail=1; fi
  fi
  net_check check-http "http://$CENTRAL_HOST:$API_PORT/api/status" || fail=1
  if [ "$pc" = pc1 ] && [ "$secrets" = 1 ] && [ "$fail" -eq 0 ]; then
    check_weather_token || fail=1
  fi
  net_check check-kafka "$KAFKA_BOOTSTRAP" || fail=1
  if [ "$NET_TIMEOUTS" -gt 0 ]; then
    helper check-egress || true
  fi
  if [ "$fail" -ne 0 ]; then
    say "Hay comprobaciones fallidas: no se arranca nada. [TIMEOUT] = la red de este PC bloquea el puerto"
    say "(pruebe otra red); [CERTIFICADO] nunca se ignora; RECHAZADO = token de WM_W distinto del de Central."
    return 1
  fi
  say "Todas las comprobaciones de $pc son correctas."
}

# ------------------------------------------------------------------------------
# Ciudades de WM_W (fichero generado en WM_W/, releído en caliente por WM_W)
# ------------------------------------------------------------------------------
gen_cities() {  # $1 = N estaciones, $2 = --reset (opcional). Código 4 = aviso de límite de OpenWeather
  [ "$LEGACY_WS" = 1 ] && { say "WS_IDS definido en lab.local.conf: WM_W usa WM_W/$WM_W_CITIES_FILE tal como esté."; return 0; }
  docker run --rm --user "$(id -u):$(id -g)" -v "$ROOT/deploy:/deploy:ro" -v "$ROOT/WM_W:/wmw" "$IMAGE" \
    python /deploy/lab_check.py gen-cities "/deploy/$(basename "$STATIONS_FILE")" "/wmw/$WM_W_CITIES_FILE" "$1" ${2:-}
}

# ------------------------------------------------------------------------------
# Componentes
# ------------------------------------------------------------------------------
ERRORS=()
add_error() { ERRORS+=("$*"); say "ERROR: $*"; }

create_component() {  # lanza el componente con docker_run.sh en un contenedor con nombre fijo
  local comp="$1" name id port
  name="$(container_of "$comp")"
  case "$comp" in
    wm-w)
      WM_CONTAINER_NAME="$name" ./docker_run.sh weather "http://$CENTRAL_HOST:$API_PORT" --cities "$WM_W_CITIES_FILE" >/dev/null ;;
    fo*)
      WM_CONTAINER_NAME="$name" ./docker_run.sh fo "$KAFKA_BOOTSTRAP" "$(id_of "$comp")" >/dev/null ;;
    ws*-m)
      id="$(id_of "${comp%-m}")"; port="$(ws_port "$id")"
      WM_CONTAINER_NAME="$name" ./docker_run.sh monitor "$port" "$CENTRAL_HOST:$CENTRAL_TLS_PORT" "$id" \
        --loc "$(ws_loc "$id")" --registry "https://$CENTRAL_HOST:$REGISTRY_PORT" \
        --registry-ca /data/certs/registry_cert.pem --central-ca /data/certs/central_cert.pem >/dev/null ;;
    ws*-e)
      id="$(id_of "${comp%-e}")"
      WM_CONTAINER_NAME="$name" ./docker_run.sh engine "$KAFKA_BOOTSTRAP" "localhost:$(ws_port "$id")" >/dev/null ;;
    *) return 1 ;;
  esac
}

wm_w_uses_cities_file() {  # el contenedor de WM_W existente se creó con el fichero de ciudades actual
  docker inspect -f '{{join .Args " "}}' "$(container_of wm-w)" 2>/dev/null | grep -q -- "--cities $WM_W_CITIES_FILE"
}

current_image_id() { docker images -q --no-trunc "$IMAGE" 2>/dev/null | head -1; }

container_outdated() {  # $1 = componente: 0 si su contenedor se creó con una imagen distinta de la actual
  # 'docker start' reanuda el contenedor con el código de la imagen con que se CREÓ: tras un 'git pull' y
  # 'setup' (imagen reconstruida) seguiría ejecutando el código anterior. Sin datos suficientes: no.
  local img cur
  img="$(docker inspect -f '{{.Image}}' "$(container_of "$1")" 2>/dev/null)"
  cur="$(current_image_id)"
  [ -n "$img" ] && [ -n "$cur" ] && [ "$img" != "$cur" ]
}

start_component() {  # devuelve 0 si queda en marcha; los errores se acumulan en ERRORS
  local comp="$1" name state id port
  name="$(container_of "$comp")"
  state="$(state_of "$comp")"
  # Detenido y creado con una imagen anterior: se recrea con el código actual (sus datos están en data/ o
  # WM_W/, montados, y se conservan). Si está en marcha no se toca: se avisa ('restart' lo actualiza).
  if [ "$state" = exited ] || [ "$state" = created ]; then
    if container_outdated "$comp"; then
      say "$comp ($name): se creó con una versión anterior del código; se recrea con la imagen actual (datos conservados)."
      docker rm -f "$name" >/dev/null; state=""
    fi
  fi
  if [ "$comp" = "wm-w" ] && [ -n "$state" ] && ! wm_w_uses_cities_file; then
    say "wm-w ($name): se creó con otro fichero de ciudades; se recrea una vez para usar WM_W/$WM_W_CITIES_FILE."
    docker rm -f "$name" >/dev/null; state=""
  fi
  # 'docker start' conserva las variables de entorno con que se creó el contenedor: si el token de .env ha
  # cambiado (setup pc1 --token), WM_W se recrea (sus datos viven en WM_W/, montado; los FO no se tocan).
  if [ "$comp" = "wm-w" ] && [ -n "$state" ] && [ "$(container_token_fp "$name")" != "$(env_token_fp)" ]; then
    say "wm-w ($name): su WM_WEATHER_TOKEN no coincide con el de .env: se recrea con el de .env (mismas ciudades; los FO no se tocan)."
    docker rm -f "$name" >/dev/null; state=""
  fi
  case "$state" in
    running)   say "$comp ($name): ya en marcha, no se duplica."
               if container_outdated "$comp"; then
                 add_error "$comp ($name) ejecuta una versión ANTERIOR del código (contenedor creado antes de actualizar la imagen). Actualícelo con: ./deploy/lab.sh $(pc_of "$comp") restart $comp"
               fi ;;
    exited|created)
      if docker start "$name" >/dev/null; then say "$comp ($name): reanudado (mismo contenedor y mismos datos)."
      else add_error "$comp: no se pudo reanudar (docker start $name)"; return 1; fi ;;
    "")
      if [[ "$comp" == ws*-m ]]; then
        id="$(id_of "${comp%-m}")"; port="$(ws_port "$id")"
        [ -n "$(ws_loc "$id")" ] || { add_error "$comp: $id no está en $STATIONS_FILE"; return 1; }
        if port_busy "$port"; then
          add_error "$comp: el puerto local $port ya está en uso por otro proceso; no se arranca $id (cambie WS_PORT_BASE en deploy/lab.local.conf)"
          return 1
        fi
      fi
      if create_component "$comp"; then say "$comp ($name): creado y arrancado."
      else add_error "$comp: no se pudo crear el contenedor $name"; return 1; fi ;;
    *) add_error "$comp ($name): estado '$state'; revíselo con 'docker ps -a'."; return 1 ;;
  esac
  return 0
}

logs_since_start() {  # log del componente desde su último arranque
  local name started
  name="$(container_of "$1")"
  started="$(docker inspect -f '{{.State.StartedAt}}' "$name" 2>/dev/null)" || return 0
  docker logs --since "$started" "$name" 2>&1
}

# Entregas de WM_W a Central: último resultado de cada WS según el log de WM_W desde su último arranque
# (lo más reciente manda). Imprime: TOTAL OK RECHAZADAS(lista|-) OTRAS(lista|-) PENDIENTES
#   RECHAZADAS = API_Central rechaza el token (HTTP 401/503): revise WM_WEATHER_TOKEN (setup pc1 --token)
#   OTRAS      = red, HTTP inesperado o WS inexistente en Central;  PENDIENTES = aún sin ningún envío
wm_w_counts() {
  local ids
  ids="$(grep -o '"WS-[0-9]*"' "WM_W/$WM_W_CITIES_FILE" 2>/dev/null | tr -d '"' | sort -u | paste -sd, -)"
  logs_since_start wm-w | awk -v ids="$ids" '
    BEGIN { n = split(ids, a, ","); for (i = 1; i <= n; i++) if (a[i] != "") { want[a[i]] = 1; total++ } }
    function ws() { return match($0, /WS-[0-9]+/) ? substr($0, RSTART, RLENGTH) : "" }
    /Comunicación con API_Central correcta para WS-/ { w = ws(); if (w != "") st[w] = "OK"; next }
    /RECHAZA las notificaciones de WS-/                { w = ws(); if (w != "") st[w] = "REJ"; next }
    /(no existe en WM_Central|no accesible .* para WS-|respondió HTTP [0-9]+ a la notificación climática de)/ {
      w = ws(); if (w != "") st[w] = "ERR" }
    END {
      ok = 0; rej = ""; err = ""; pend = 0
      for (w in want) {
        if (st[w] == "OK") ok++
        else if (st[w] == "REJ") rej = rej (rej ? "," : "") w
        else if (st[w] == "ERR") err = err (err ? "," : "") w
        else pend++
      }
      print total + 0, ok, (rej ? rej : "-"), (err ? err : "-"), pend
    }'
}

wm_w_delivery() {  # texto para el estado de WM_W (se conserva el formato "N WS en ..., M notificadas a Central")
  local total ok rej err pend
  read -r total ok rej err pend < <(wm_w_counts)
  echo "$total WS en WM_W/$WM_W_CITIES_FILE, $ok notificadas a Central$( [ "$rej" != - ] && echo " | RECHAZADAS (token, HTTP 401): $rej")$( [ "$err" != - ] && echo " | SIN entregar: $err")$( [ "${pend:-0}" -gt 0 ] && echo " | $pend aún sin enviar")"
}

wm_w_ow_issue() {  # último fallo de OpenWeather de WM_W desde su arranque, clasificado ("" si no hay o ya se recuperó)
  local last
  last="$(logs_since_start wm-w | grep -E "Imposible acceder al clima|OpenWeather vuelve a responder" | tail -n 1)"
  case "$last" in
    ""|*"vuelve a responder"*) ;;
    *"HTTP 401"*) echo "clave de OpenWeather INCORRECTA (HTTP 401): ./deploy/lab.sh setup pc1" ;;
    *"HTTP 429"*) echo "límite de peticiones de OpenWeather superado (HTTP 429): menos ciudades distintas" ;;
    *"HTTP 404"*) echo "ciudad no encontrada en OpenWeather: revise WM_W/$WM_W_CITIES_FILE" ;;
    *"Conexión con OpenWeather no disponible"*)
      echo "sin acceso a OpenWeather (red de este PC bloqueada o servicio caído): ./deploy/lab.sh check pc1" ;;
    *) echo "respuesta de OpenWeather no válida (ver ./deploy/lab.sh logs wm-w)" ;;
  esac
}

wm_w_all_delivered() { local t o r e p; read -r t o r e p < <(wm_w_counts); [ "${t:-0}" -gt 0 ] && [ "$o" = "$t" ]; }

wait_wm_w_delivery() {  # espera al primer ciclo de WM_W (máx. WM_W_WAIT s) para no resumir antes de tiempo
  local i t o r e p
  for i in $(seq 1 "${WM_W_WAIT:-20}"); do
    read -r t o r e p < <(wm_w_counts)
    [ "${p:-1}" -eq 0 ] && return 0
    sleep 1
  done
}

wait_stations_operational() {  # $1 = WS-01,WS-02: espera (máx. OPERATIONAL_WAIT s) a que Central las vea operativas
  local i out
  for i in $(seq 1 "${OPERATIONAL_WAIT:-15}"); do
    out="$(helper check-stations "http://$CENTRAL_HOST:$API_PORT" "$1" 2>/dev/null)" || return 0
    grep -qE '^WS-[0-9]{2} (SIN_ENGINE|SIN_MONITOR|NO_EXISTE)' <<< "$out" || return 0
    sleep 1
  done
}

wait_engines_linked() {  # da unos segundos a los Engines recién arrancados para enlazar con su Monitor
  local pending=("$@") still c i
  for i in $(seq 1 15); do
    still=()
    for c in "${pending[@]}"; do engine_linked "$c" || still+=("$c"); done
    pending=("${still[@]}")
    [ ${#pending[@]} -eq 0 ] && return 0
    sleep 1
  done
}

# Último estado de un Monitor según su log desde el último arranque: lo más reciente manda, así que un
# "Autenticado" antiguo no oculta una pérdida posterior. Imprime "ESTADO|mensaje":
#   AUTH        autenticado en Central (sin pérdida posterior)
#   DEFINITIVO  rechazo que no se arregla reintentando: credencial no vigente, claves revocadas, alta rechazada
#               por WM_Registry, certificado de Central no válido o baja voluntaria
#   PENDIENTE   aún no autenticado o reintentando (red, Registry o Central no accesibles)
MON_AUTH_OK='Autenticado en Central|Re-autenticación exitosa'
MON_AUTH_FATAL='DENEGÓ la autenticación: credencial inválida|se ha TRANSFERIDO a otro equipo|RECHAZÓ la autenticación: claves revocadas|REVOCÓ las claves|WM_Registry RECHAZÓ el alta|Certificado de WM_Central NO VÁLIDO|DENEGÓ la autenticación: token caducado|Estación dada de baja en WM_Registry'
MON_AUTH_LOST='Imposible conectar con WM_Central|Se perdió la conexión|WM_Registry no responde|Fallo de conexión segura con WM_Registry|DENEGÓ la autenticación'
monitor_auth_state() {
  logs_since_start "$1" | awk -v ok="$MON_AUTH_OK" -v fatal="$MON_AUTH_FATAL" -v lost="$MON_AUTH_LOST" '
    $0 ~ ok    { st = "AUTH"; msg = ""; next }
    $0 ~ fatal { st = "DEFINITIVO"; msg = $0; next }
    $0 ~ lost  { if (st != "DEFINITIVO") { st = "PENDIENTE"; msg = $0 }; next }
    END {
      if (st == "") st = "PENDIENTE"
      sub(/^[^]]*\][ \t]*(\[[^]]*\][ \t]*)?/, "", msg)
      print st "|" substr(msg, 1, 120)
    }'
}
monitor_authenticated() { [ "$(monitor_auth_state "$1" | cut -d'|' -f1)" = AUTH ]; }
engine_linked()         { grep -q "ID asignado por el Monitor" <<< "$(logs_since_start "$1")"; }
monitor_renewed()       { grep -qE "(Credencial renovada|Alta completada) en WM_Registry" <<< "$(logs_since_start "$1")"; }

declare -A MON_FATAL=()   # Monitores con rechazo definitivo en esta ejecución: su Engine no se arranca
declare -A BLOCKED_WS=()  # WS-NN -> motivo: no se arrancan (credencial no vigente tras el preflight)

wait_monitors_auth() {  # espera (en paralelo, máx. MONITOR_AUTH_WAIT s) a que los Monitores se autentiquen
  local pending=("$@") still c i st
  for i in $(seq 1 "${MONITOR_AUTH_WAIT:-30}"); do
    still=()
    for c in "${pending[@]}"; do
      st="$(monitor_auth_state "$c")"
      case "${st%%|*}" in
        AUTH) say "$c: autenticado en Central." ;;
        DEFINITIVO)
          MON_FATAL["$c"]="${st#*|}"
          local hint="./deploy/lab.sh creds status y ./deploy/lab.sh logs $c"
          [[ "${st#*|}" == *revoca* || "${st#*|}" == *REVOC* ]] && hint="claves revocadas: renueve desde el menú del Monitor con 'k' (./deploy/lab.sh attach $c)"
          [[ "${st#*|}" == *TRANSFERIDO* ]] && hint="la identidad se transfirió a otro PC; para traerla aquí: ./deploy/lab.sh recover"
          [[ "${st#*|}" == *"credencial inválida"* ]] && hint="credencial no vigente: ./deploy/lab.sh recover (frase de recuperación del equipo)"
          add_error "$c: rechazo definitivo (${st#*|}). Su Engine NO se arranca. Qué hacer: $hint" ;;
        *) still+=("$c") ;;
      esac
    done
    pending=("${still[@]}")
    [ ${#pending[@]} -eq 0 ] && return 0
    sleep 1
  done
  for c in "${pending[@]}"; do
    st="$(monitor_auth_state "$c")"; local msg="${st#*|}"
    say "AVISO: $c no se ha autenticado en ${MONITOR_AUTH_WAIT:-30} s${msg:+ (último aviso: $msg)}. Su Engine se arranca y reintentará (./deploy/lab.sh logs $c)."
  done
}

start_stations() {  # arranca Monitores por tandas (sin saturar Central/Registry) y después sus Engines
  local comps=("$@") batch=() c m
  local -a monitors=()
  for c in "${comps[@]}"; do [[ "$c" == *-m ]] && monitors+=("$c"); done
  # Engines pedidos sin su Monitor (p. ej. 'start ws05-e')
  for c in "${comps[@]}"; do
    [[ "$c" == *-e ]] && ! printf '%s\n' "${comps[@]}" | grep -qx "${c%-e}-m" && start_component "$c"
  done
  while [ ${#monitors[@]} -gt 0 ]; do
    batch=("${monitors[@]:0:$STARTUP_BATCH}"); monitors=("${monitors[@]:$STARTUP_BATCH}")
    local waiting=() ok=() new_ports=()
    for m in "${batch[@]}"; do
      [ -z "$(state_of "$m")" ] && new_ports+=("$(ws_port "$(id_of "${m%-m}")")")
    done
    refresh_busy_ports "${new_ports[@]}"
    for m in "${batch[@]}"; do
      local before; before="$(state_of "$m")"
      if start_component "$m"; then
        ok+=("$m"); [ "$before" != "running" ] && waiting+=("$m")
      fi
    done
    [ ${#waiting[@]} -gt 0 ] && wait_monitors_auth "${waiting[@]}"
    for m in "${ok[@]}"; do
      [ -n "${MON_FATAL[$m]:-}" ] && continue
      printf '%s\n' "${comps[@]}" | grep -qx "${m%-m}-e" && start_component "${m%-m}-e"
    done
  done
}

stop_component() {
  local comp="$1" name state
  name="$(container_of "$comp")"
  state="$(state_of "$comp")"
  if [ "$state" = "running" ]; then
    docker stop -t 5 "$name" >/dev/null && say "$comp ($name): detenido (sus datos persistentes se conservan)."
  elif [ -z "$state" ]; then
    say "$comp: no existe."
  else
    say "$comp ($name): ya estaba detenido."
  fi
}

start_list() {  # arranca en orden: WM_W y operarios directamente; estaciones por tandas
  local c id st=() skipped=""
  for c in "$@"; do
    if [[ "$c" == ws* ]]; then
      id="$(id_of "${c%-[me]}")"
      if [ -n "${BLOCKED_WS[$id]:-}" ] && [ "$(state_of "$c")" != running ]; then
        [[ " $skipped " == *" $id "* ]] || { say "$id: NO se arranca (Monitor ni Engine): ${BLOCKED_WS[$id]}"; skipped+=" $id"; }
        continue
      fi
      st+=("$c")
    else
      start_component "$c"
    fi
  done
  [ ${#st[@]} -gt 0 ] && start_stations "${st[@]}"
  return 0
}

# ------------------------------------------------------------------------------
# Plan (--dry-run), resumen y estado
# ------------------------------------------------------------------------------
print_plan() {
  local pc="$1" id c st
  local docker_state=0; docker_ok && docker_state=1
  say "PLAN para $pc (--dry-run: no se ejecuta nada)"
  if [ "$pc" = pc1 ]; then
    say "Operarios: ${#FO_LIST[@]} (${FO_LIST[0]}..${FO_LIST[-1]}) | WM_W atiende ${#WS_LIST[@]} estaciones (WS_N=$WS_N)"
    printf "%-8s %-16s %-7s %s\n" "COMPON." "CONTENEDOR" "ID" "ESTADO ACTUAL"
    for c in wm-w $(for id in "${FO_LIST[@]}"; do short_of "$id"; done); do
      st="-"; [ "$docker_state" = 1 ] && st="$(state_of "$c")" && st="${st:-se creará}"
      printf "%-8s %-16s %-7s %s\n" "$c" "$(container_of "$c")" "$( [ "$c" = wm-w ] && echo WM_W || id_of "$c")" "$st"
    done
    say "Ciudades de WM_W (WM_W/$WM_W_CITIES_FILE; se conservan las ya cambiadas en ejecución):"
    for id in "${WS_LIST[@]}"; do printf "  %-6s %s\n" "$id" "${ST_CITY[$id]:-?}"; done
    local distinct; distinct="$(for id in "${WS_LIST[@]}"; do echo "${ST_CITY[$id]:-}" | tr 'A-Z' 'a-z'; done | sort -u | grep -c .)"
    say "Ciudades distintas: $distinct -> $((distinct * 15)) consultas/min a OpenWeather (límite gratuito: 60)."
    if [ "$distinct" -gt 4 ]; then say "AVISO: más de 4 ciudades distintas superan el límite gratuito de OpenWeather."
    elif [ "$distinct" -eq 4 ]; then say "AVISO: 4 ciudades distintas quedan justo en el límite gratuito (60/min), sin margen."; fi
  else
    say "Estaciones: ${#WS_LIST[@]} (${WS_LIST[0]}..${WS_LIST[-1]}), cada una con Monitor y Engine"
    printf "%-8s %-16s %-7s %-6s %-22s %s\n" "COMPON." "CONTENEDOR" "ID" "PUERTO" "UBICACIÓN" "ESTADO ACTUAL"
    for id in "${WS_LIST[@]}"; do
      for c in "$(short_of "$id")-m" "$(short_of "$id")-e"; do
        st="-"; [ "$docker_state" = 1 ] && st="$(state_of "$c")" && st="${st:-se creará}"
        printf "%-8s %-16s %-7s %-6s %-22s %s\n" "$c" "$(container_of "$c")" "$id" "$(ws_port "$id")" \
          "$( [[ "$c" == *-m ]] && ws_loc "$id" || echo "(Engine)")" "$st"
      done
    done
  fi
}

cmd_status() {  # estado del contenedor, autenticación/enlace/entregas y, si algo falla, su último aviso
  local pc="$1"; shift
  local comps c name state detail last bad=0 ok st ow old_code
  if [ $# -gt 0 ]; then comps="$(expand_components "$pc" "$@")" || exit 1; else comps="$(components_of "$pc")"; fi
  printf "%-8s %-16s %-26s %s\n" "COMPON." "CONTENEDOR" "ESTADO" "DETALLE"
  for c in $comps; do
    name="$(container_of "$c")"
    state="$(docker ps -a --filter "name=^${name}\$" --format '{{.Status}}')"
    detail=""; ok=1; old_code=0
    if [ "$(state_of "$c")" = "running" ] && container_outdated "$c"; then old_code=1; fi
    if [ "$(state_of "$c")" = "running" ]; then
      case "$c" in
        wm-w)  detail="$(wm_w_delivery)"; wm_w_all_delivered || ok=0
               ow="$(wm_w_ow_issue)"; [ -n "$ow" ] && { detail+=" | OpenWeather: $ow"; ok=0; } ;;
        fo*)   detail="$(id_of "$c")" ;;
        *-m)   st="$(monitor_auth_state "$c")"
               case "${st%%|*}" in
                 AUTH)       detail="$(id_of "${c%-m}") autenticado en Central (puerto $(ws_port "$(id_of "${c%-m}")"))" ;;
                 DEFINITIVO) detail="$(id_of "${c%-m}") SIN autenticar: rechazo definitivo"; ok=0 ;;
                 *)          detail="$(id_of "${c%-m}") SIN autenticar (aún no o reintentando)"; ok=0 ;;
               esac ;;
        *-e)   if engine_linked "$c"; then detail="enlazado con su Monitor"; else detail="SIN enlace con su Monitor"; ok=0; fi ;;
      esac
      if [ "$old_code" = 1 ]; then
        detail="CÓDIGO ANTERIOR (actualizar: ./deploy/lab.sh $pc restart $c) | $detail"; ok=0
      fi
      # El último aviso solo se muestra si el componente NO está bien (un aviso antiguo ya superado confunde)
      if [ "$ok" = 0 ] || [[ "$c" == fo* ]]; then
        last="$(logs_since_start "$c" | grep -E "ERROR|AVERIADA|RECHAZ|DENEG|REVOC|no accesible|Imposible conectar|FALLO|KAFKA\] (Aviso|Esperando)" | tail -1 | cut -c1-120)"
        [ -n "$last" ] && detail="$detail | último aviso: $last"
      fi
      [ "$ok" = 1 ] || bad=1
    else
      [ -n "$state" ] && bad=1
    fi
    printf "%-8s %-16s %-26s %s\n" "$c" "$name" "${state:-no creado}" "$detail"
  done
  return $bad
}

summary() {  # resumen final de 'up' / 'start': contenedores, autenticación, enlaces y entregas, por separado
  local pc="$1"; shift
  local c comps engines=() rc=0
  comps="$(expand_components "$pc" "$@")"
  for c in $comps; do
    [[ "$c" == *-e ]] && [ "$(state_of "$c")" = running ] && engines+=("$c")
  done
  [ ${#engines[@]} -gt 0 ] && wait_engines_linked "${engines[@]}"
  grep -qx wm-w <<< "$comps" && [ "$(state_of wm-w)" = running ] && wait_wm_w_delivery
  echo
  say "=== Resumen de $pc ==="
  cmd_status "$pc" "$@" || rc=1

  local n_req=0 n_run=0 m_req=0 m_auth=0 e_req=0 e_link=0 f_req=0 f_run=0 renewed=() id
  for c in $comps; do
    n_req=$((n_req + 1)); [ "$(state_of "$c")" = running ] && n_run=$((n_run + 1))
    case "$c" in
      *-m) m_req=$((m_req + 1)); [ "$(state_of "$c")" = running ] && monitor_authenticated "$c" && m_auth=$((m_auth + 1))
           [ "$(state_of "$c")" = running ] && monitor_renewed "$c" && renewed+=("$(id_of "${c%-m}")") ;;
      *-e) e_req=$((e_req + 1)); [ "$(state_of "$c")" = running ] && engine_linked "$c" && e_link=$((e_link + 1)) ;;
      fo*) f_req=$((f_req + 1)); [ "$(state_of "$c")" = running ] && f_run=$((f_run + 1)) ;;
    esac
  done
  echo
  printf "  %-34s %s\n" "Contenedores en marcha:" "$n_run/$n_req"
  if [ "$pc" = pc2 ]; then
    printf "  %-34s %s\n" "Monitors autenticados en Central:" "$m_auth/$m_req"
    printf "  %-34s %s\n" "Engines enlazados con su Monitor:" "$e_link/$e_req"
    [ "$m_auth" = "$m_req" ] && [ "$e_link" = "$e_req" ] || rc=1
    local ws_ids n_op=0 n_ws=0 line not_op=()
    ws_ids="$(for c in $comps; do [[ "$c" == *-m ]] && id_of "${c%-m}"; done | paste -sd, -)"
    if [ -n "$ws_ids" ]; then
      wait_stations_operational "$ws_ids"
      while read -r line; do
        [[ "$line" =~ ^WS-[0-9]{2}\  ]] || continue
        n_ws=$((n_ws + 1))
        if [[ "$line" == *" OPERATIVA"* ]]; then n_op=$((n_op + 1)); else not_op+=("$line"); fi
      done < <(helper check-stations "http://$CENTRAL_HOST:$API_PORT" "$ws_ids" 2>/dev/null)
      if [ "$n_ws" -gt 0 ]; then
        printf "  %-34s %s\n" "Estaciones operativas según Central:" "$n_op/$n_ws (Monitor conectado y Engine OK)"
        [ ${#not_op[@]} -gt 0 ] && printf '    - %s\n' "${not_op[@]}"
        [ "$n_op" = "$n_ws" ] || rc=1
      else
        printf "  %-34s %s\n" "Estaciones operativas según Central:" "no se pudo consultar API_Central"
        rc=1
      fi
    fi
  else
    printf "  %-34s %s\n" "Operarios (FO) en marcha:" "$f_run/$f_req"
    if grep -qx wm-w <<< "$comps"; then
      local t o r e p
      read -r t o r e p < <(wm_w_counts)
      printf "  %-34s %s\n" "Notificaciones de WM_W aceptadas:" "$o/$t WS$( [ "$r" != - ] && echo " (Central RECHAZA el token: ./deploy/lab.sh setup pc1 --token)")"
      [ "$(state_of wm-w)" = running ] && wm_w_all_delivered || rc=1
      local ow; ow="$(wm_w_ow_issue)"
      printf "  %-34s %s\n" "Consultas de WM_W a OpenWeather:" "${ow:-correctas}"
      [ -z "$ow" ] || rc=1
    fi
  fi
  [ "$n_run" = "$n_req" ] || rc=1
  if [ ${#BLOCKED_WS[@]} -gt 0 ]; then
    say "Estaciones NO arrancadas:"
    for id in $(printf '%s\n' "${!BLOCKED_WS[@]}" | sort -V); do echo "  - $id: ${BLOCKED_WS[$id]}"; done
    rc=1
  fi
  if [ ${#ERRORS[@]} -gt 0 ]; then
    say "Errores (${#ERRORS[@]}):"
    printf '  - %s\n' "${ERRORS[@]}"
    rc=1
  fi
  if [ ${#renewed[@]} -gt 0 ] && ! recovery_enabled; then
    say "Credenciales renovadas en esta sesión: ${renewed[*]}. Las copias .wmcred anteriores ya NO sirven para ellas:"
    say "       al terminar, './deploy/lab.sh pc2 stop' y acepte la copia cifrada (o ./deploy/lab.sh creds backup)."
  fi
  if [ "$rc" -eq 0 ]; then say "Todos los componentes están en marcha y conectados."
  else say "Despliegue INCOMPLETO: revise el detalle anterior (./deploy/lab.sh logs <componente>)."; fi
  say "Menús: ./deploy/lab.sh attach <componente> (salir sin detenerlo: Ctrl-P Ctrl-Q)"
  return $rc
}

warn_extra() {  # componentes en marcha por encima de la cantidad pedida: no se detienen sin pedirlo
  local pc="$1" c extra=() wanted
  wanted="$( [ "$pc" = pc1 ] && for id in "${FO_LIST[@]}"; do short_of "$id"; done
             [ "$pc" = pc2 ] && for id in "${WS_LIST[@]}"; do echo "$(short_of "$id")-m"; echo "$(short_of "$id")-e"; done )"
  for c in $(existing_components "$pc"); do
    [ "$c" = wm-w ] && continue
    grep -qx -- "$c" <<< "$wanted" || { [ "$(state_of "$c")" = running ] && extra+=("$c"); }
  done
  if [ ${#extra[@]} -gt 0 ]; then
    # Agrupados por estación (ws07 = ws07-m y ws07-e) y en orden
    local list; list="$(printf '%s\n' "${extra[@]}" | sed 's/-[me]$//' | sort -u -V | tr '\n' ' ')"
    say "AVISO: siguen en marcha, fuera de la cantidad pedida (no se detienen sin pedirlo): ${list% }"
    say "       Para detenerlos: ./deploy/lab.sh $pc stop ${list% }"
  fi
  return 0
}

# ------------------------------------------------------------------------------
# Órdenes por PC
# ------------------------------------------------------------------------------
cmd_up() {
  local pc="$1"; shift
  local fo_set=0 ws_set=0 c
  load_counts "$pc"
  while [ $# -gt 0 ]; do
    case "$1" in
      --fo|--ws)
        [ $# -ge 2 ] || die "falta el número tras $1"
        if [ "$1" = --fo ]; then
          [ "$pc" = pc1 ] || die "--fo solo se usa en pc1 (los operarios se despliegan en el PC 1)"
          check_count "$2" "$MAX_FO" --fo; FO_N=$((10#$2)); fo_set=1
        else
          check_count "$2" "$MAX_WS" --ws; WS_N=$((10#$2)); ws_set=1
        fi
        shift 2 ;;
      --fo=*|--ws=*) set -- "${1%%=*}" "${1#*=}" "${@:2}" ;;
      --dry-run) DRY_RUN=1; shift ;;
      *) die "opción desconocida para '$pc up': $1 (uso: ./deploy/lab.sh $pc up $( [ "$pc" = pc1 ] && echo "[--fo N] ")[--ws N] [--dry-run])" ;;
    esac
  done
  [ "$fo_set" = 1 ] && [ "$LEGACY_FO" = 1 ] && die "deploy/lab.local.conf define FO_IDS: quítelo para elegir la cantidad con --fo"
  [ "$ws_set" = 1 ] && [ "$LEGACY_WS" = 1 ] && die "deploy/lab.local.conf define WS_IDS: quítelo para elegir la cantidad con --ws"
  load_stations
  build_lists
  validate_ws_list
  if [ "$DRY_RUN" = 1 ]; then print_plan "$pc"; return 0; fi

  need_docker "$pc" up
  ensure_image
  cmd_check "$pc" || exit 1
  save_counts "$pc"
  if [ "$pc" = pc1 ]; then
    local rc=0
    gen_cities "$WS_N" || rc=$?
    [ "$rc" -eq 0 ] || [ "$rc" -eq 4 ] || die "no se pudieron generar las ciudades de WM_W"
    [ "$rc" -eq 4 ] && ERRORS+=("Ciudades de WM_W por encima del límite gratuito de OpenWeather (ver aviso anterior)")
    say "Arrancando WM_W y ${#FO_LIST[@]} operarios..."
    start_list wm-w $(for id in "${FO_LIST[@]}"; do short_of "$id"; done)
  else
    verify_certs >/dev/null || die "certificados ausentes o no autorizados: ejecute ./deploy/lab.sh setup pc2"
    creds_preflight "${WS_LIST[@]}"
    say "Arrancando ${#WS_LIST[@]} estaciones (Monitores por tandas de $STARTUP_BATCH, cada Engine tras su Monitor)..."
    start_list $(for id in "${WS_LIST[@]}"; do echo "$(short_of "$id")-m"; echo "$(short_of "$id")-e"; done)
  fi
  warn_extra "$pc"
  if [ "$pc" = pc1 ]; then
    summary "$pc" wm-w $(for id in "${FO_LIST[@]}"; do short_of "$id"; done)
  else
    summary "$pc" $(for id in "${WS_LIST[@]}"; do short_of "$id"; done)
  fi
}

cmd_pc() {
  local pc="$1" action="${2:-}"
  shift; [ $# -gt 0 ] && shift
  local comps c
  if [ "$action" = up ]; then cmd_up "$pc" "$@"; return $?; fi
  need_docker "$pc" "$action"
  load_counts "$pc"; build_lists
  case "$action" in
    start|stop|restart|down)
      if [ $# -gt 0 ]; then comps="$(expand_components "$pc" "$@")" || exit 1; else comps="$(components_of "$pc")"; fi
      if [ "$action" = start ] || [ "$action" = restart ]; then
        ensure_image; load_stations
        # Antes de detener (restart) o arrancar nada: si la red o los certificados fallan, todo queda como estaba
        run_checks "$pc" "$(grep -qx wm-w <<< "$comps" && echo 1 || echo 0)" ||
          die "no se $( [ "$action" = restart ] && echo "reinicia" || echo "arranca") nada (los componentes en marcha siguen igual)."
        [ "$pc" = pc2 ] && { verify_certs >/dev/null || die "certificados ausentes o no autorizados: ejecute ./deploy/lab.sh setup pc2"; }
        # shellcheck disable=SC2046
        [ "$pc" = pc2 ] && creds_preflight $(for c in $comps; do [[ "$c" == ws*-m ]] && id_of "${c%-m}"; done)
      fi
      [ "$action" = restart ] || [ "$action" = stop ] && for c in $comps; do stop_component "$c"; done
      if [ "$action" = down ]; then
        for c in $comps; do
          [ -n "$(state_of "$c")" ] && docker rm -f "$(container_of "$c")" >/dev/null && say "$c ($(container_of "$c")): contenedor eliminado."
        done
        say "Datos persistentes conservados en data/ (certificados, credenciales y estado de los Engine)."
      fi
      if [ "$pc" = pc2 ] && { [ "$action" = stop ] || [ "$action" = down ]; } && grep -q -- '-m$' <<< "$comps"; then
        offer_session_backup
      fi
      if [ "$action" = start ] || [ "$action" = restart ]; then
        # shellcheck disable=SC2086
        start_list $comps
        # shellcheck disable=SC2086
        summary "$pc" $comps
      fi ;;
    status) cmd_status "$pc" "$@" ;;
    cities)
      [ "$pc" = pc1 ] || die "las ciudades de WM_W se gestionan en pc1"
      ensure_image
      local rc=0; gen_cities "$WS_N" "$( [ "${1:-}" = --reset ] && echo --reset)" || rc=$?
      [ "$rc" -eq 0 ] || [ "$rc" -eq 4 ] || exit 1 ;;
    terminals) cmd_terminals "$pc" "$@" ;;
    *) usage; exit 1 ;;
  esac
}

cmd_logs() {
  local comp="${1:-}" n=100 follow=""
  [ -n "$comp" ] || die "uso: ./deploy/lab.sh logs <componente> [-n N] [-f]"
  shift
  while [ $# -gt 0 ]; do
    case "$1" in
      -n) [[ "${2:-}" =~ ^[0-9]+$ ]] || die "-n necesita un número"; n="$2"; shift 2 ;;
      -f) follow="-f"; shift ;;
      *) die "opción desconocida: $1" ;;
    esac
  done
  pc_of "$comp" >/dev/null || die "componente desconocido: $comp"
  need_docker logs "$comp"
  [ -n "$(state_of "$comp")" ] || die "$comp no existe (./deploy/lab.sh $(pc_of "$comp") start $comp)"
  exec docker logs --tail "$n" $follow "$(container_of "$comp")"
}

cmd_attach() {
  local comp="${1:-}" name
  [ -n "$comp" ] || die "uso: ./deploy/lab.sh attach <componente>"
  pc_of "$comp" >/dev/null || die "componente desconocido: $comp"
  need_docker attach "$comp"
  name="$(container_of "$comp")"
  [ "$(state_of "$comp")" = "running" ] || die "$comp no está en marcha (./deploy/lab.sh $(pc_of "$comp") start $comp)"
  say "Conectado a $comp ($name). Salir SIN detenerlo: Ctrl-P Ctrl-Q"
  # 'docker attach' no repite la salida anterior: tras conectarse se envía SIGWINCH al componente, que
  # vuelve a mostrar su menú (y su prompt) sin tener que pulsar Enter. SIGWINCH no detiene ningún proceso.
  ( sleep 0.7; docker kill --signal=WINCH "$name" >/dev/null 2>&1 || true ) &
  exec docker attach --sig-proxy=false "$name"
}

TERMINALS_MAX=8   # sin selección explícita no se abren más pestañas que estas
cmd_terminals() {
  local pc="$1"; shift
  local comps c args=() n
  if [ $# -gt 0 ]; then comps="$(expand_components "$pc" "$@")" || exit 1
  else
    comps="$(for c in $(components_of "$pc"); do [ "$(state_of "$c")" = running ] && echo "$c"; done)"
    n="$(grep -c . <<< "$comps")"
    if [ "$n" -gt "$TERMINALS_MAX" ]; then
      say "Hay $n componentes en marcha: indique cuáles abrir, p. ej.:"
      say "  ./deploy/lab.sh $pc terminals $( [ "$pc" = pc1 ] && echo "wm-w fo01 fo07" || echo "ws01 ws05-m")"
      say "o conéctese a uno con: ./deploy/lab.sh attach <componente>"
      return 0
    fi
  fi
  if ! command -v gnome-terminal >/dev/null 2>&1; then
    say "gnome-terminal no está disponible. Abra un terminal por componente y ejecute:"
    for c in $comps; do echo "    ./deploy/lab.sh attach $c"; done
    return 0
  fi
  # Una sola ventana: la primera orden la abre y las siguientes añaden una pestaña por componente
  local first=1
  for c in $comps; do
    if [ "$first" = 1 ]; then args=(--window); first=0; else args=(--tab); sleep 0.3; fi
    gnome-terminal "${args[@]}" --title="WaterManagement $c" -- \
      bash -c "cd '$ROOT' && ./deploy/lab.sh attach $c; echo; read -rp 'Pulse Intro para cerrar...'" >/dev/null 2>&1
  done
  say "Abiertas $(grep -c . <<< "$comps") pestañas: $(echo $comps)"
}

usage() { sed -n '2,/^# =====/p' "$0" | sed 's/^# \{0,1\}//'; }

# ------------------------------------------------------------------------------
# Copia cifrada de credenciales de las WS (cambio de PC): deploy/lab_creds.py dentro de la imagen.
# La contraseña se pide por el terminal (nunca en argumentos, variables de entorno ni logs). Las únicas
# consultas a WM_Registry son de solo lectura (lista de estaciones y verificación de credenciales).
# ------------------------------------------------------------------------------
CREDS_DEFAULT_DIR="${WM_CREDS_DIR:-$HOME/wm_credenciales}"

creds_run() {  # $1 = datos ro|rw, $2 = montaje adicional "dir:/x[:ro]" o ""; resto = argumentos del ayudante
  local data_mode="$1" extra="$2"; shift 2
  local tty=-i mounts=(-v "$ROOT/deploy:/deploy:ro" -v "$ROOT/data:/data:$data_mode")
  [ -t 0 ] && [ -t 1 ] && tty=-it
  [ -n "$extra" ] && mounts+=(-v "$extra")
  mkdir -p "$ROOT/data" 2>/dev/null || true
  docker run --rm $tty --network host "${mounts[@]}" "$IMAGE" python /deploy/lab_creds.py "$@"
}

REGISTRY_ARGS=()
registry_args() {  # consultas a Registry solo con su certificado autorizado (huella fijada en lab.conf)
  REGISTRY_ARGS=()
  if [ -f "$CERT_DIR/registry_cert.pem" ] && helper verify-cert /certs/registry_cert.pem "$REGISTRY_CERT_SHA256" "$CENTRAL_HOST" >/dev/null 2>&1; then
    REGISTRY_ARGS=(--registry "https://$CENTRAL_HOST:$REGISTRY_PORT" --ca /data/certs/registry_cert.pem)
  fi
}

inside_repo() {  # $1 = ruta absoluta; 0 si está dentro del repositorio (la copia nunca debe ir a GitHub)
  case "$1/" in "$ROOT/"*) return 0 ;; esac
  return 1
}

running_monitors() {  # WS-NN de los Monitores en marcha (separadas por comas)
  docker ps --filter "label=wm.lab=1" --filter "status=running" --format '{{.Names}}' 2>/dev/null |
    sed -n "s/^${LAB_PREFIX}_ws\([0-9][0-9]\)_m$/WS-\1/p" | paste -sd, -
}

latest_wmcred() {  # copia .wmcred más reciente en las carpetas habituales (descargas de Google Drive)
  ls -t "$HOME"/Descargas/*.wmcred "$HOME"/Downloads/*.wmcred "$CREDS_DEFAULT_DIR"/*.wmcred 2>/dev/null | head -1
}

creds_restore_file() {  # $1 = fichero, $2.. = opciones para el ayudante (--solo, --sustituir)
  local file="$1"; shift
  [ -f "$file" ] || { say "ERROR: no existe el fichero $file"; return 1; }
  local dir base; dir="$(cd "$(dirname "$file")" && pwd -P)"; base="$(basename "$file")"
  registry_args
  [ ${#REGISTRY_ARGS[@]} -gt 0 ] || say "AVISO: sin el certificado autorizado de WM_Registry no se puede comprobar qué credencial es la vigente (./deploy/lab.sh setup pc2)."
  creds_run rw "$dir:/in:ro" restore --file "/in/$base" --data /data --en-marcha "$(running_monitors)" \
    ${REGISTRY_ARGS[@]+"${REGISTRY_ARGS[@]}"} "$@"
}

creds_offer_restore() {  # $1 = texto del motivo; $2.. = opciones de restore. 0 si se restauró
  local reason="$1" file def answer rc tries=0; shift
  if ! [ -t 0 ]; then
    say "AVISO: $reason. Restaure la copia con: ./deploy/lab.sh creds restore <fichero.wmcred>"
    return 1
  fi
  say "$reason."
  def="$(latest_wmcred)"
  while :; do
    if [ -n "$def" ]; then
      read -r -e -p "[lab] Fichero .wmcred a restaurar [$def] (n = continuar sin restaurar): " answer || answer=n
      file="${answer:-$def}"
    else
      read -r -e -p "[lab] Ruta del fichero .wmcred (p. ej. ~/Descargas/wm_credenciales_....wmcred; n = continuar sin restaurar): " answer || answer=n
      file="$answer"
    fi
    case "$file" in n|N|no|NO|"") say "Se continúa sin restaurar credenciales."; return 1 ;; esac
    file="${file/#\~/$HOME}"
    rc=0; creds_restore_file "$file" "$@" || rc=$?
    [ "$rc" -eq 0 ] && return 0
    [ "$rc" -eq 3 ] && die "restauración detenida (ver instrucciones anteriores); no se arranca nada."
    [ "$rc" -eq 5 ] && die "cancelado."
    tries=$((tries + 1)); [ "$tries" -ge 3 ] && die "no se pudo restaurar la copia."
    def=""
  done
}

# ------------------------------------------------------------------------------
# Recuperación de estaciones con la frase de recuperación del equipo (WM_Registry POST /api/recover).
# La frase se pide dentro del ayudante (terminal sin eco). Sin terminal se toma de WM_RECOVERY_PASSPHRASE y
# se le pasa por la ENTRADA ESTÁNDAR (nunca como argumento ni como variable del contenedor). Nunca se guarda.
# ------------------------------------------------------------------------------
holder_id() {  # identificador NO secreto de este equipo (se guarda en deploy/lab_state.local, que se borra con el PC)
  local f="$STATE_DIR/holder" h
  if [ -r "$f" ] && h="$(head -1 "$f")" && [[ "$h" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$ ]]; then echo "$h"; return 0; fi
  h="$(hostname -s 2>/dev/null | tr -cd 'A-Za-z0-9-' | cut -c1-24)"; h="${h:-pc}-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')"
  [[ "$h" =~ ^[A-Za-z0-9] ]] || h="pc$h"
  mkdir -p "$STATE_DIR" 2>/dev/null && printf '%s\n' "$h" > "$f" 2>/dev/null || true
  echo "$h"
}

RECOVERY_STATE=""
recovery_enabled() {  # 0 si WM_Registry tiene la recuperación por frase configurada (consulta de solo lectura)
  if [ -z "$RECOVERY_STATE" ]; then
    registry_args
    RECOVERY_STATE="DISABLED"
    [ ${#REGISTRY_ARGS[@]} -gt 0 ] &&
      RECOVERY_STATE="$(creds_run ro "" recovery-status "${REGISTRY_ARGS[@]}" </dev/null 2>/dev/null | tail -1)"
  fi
  [ "$RECOVERY_STATE" = ENABLED ]
}

creds_recover() {  # $1 = WS-01,WS-02...; $2.. = opciones (--transferir). Códigos de deploy/lab_creds.py
  local ids="$1" rc=0; shift
  registry_args
  [ ${#REGISTRY_ARGS[@]} -gt 0 ] || { say "ERROR: falta el certificado autorizado de WM_Registry: ./deploy/lab.sh setup pc2"; return 1; }
  local args=(recover --data /data --ws "$ids" --holder "$(holder_id)" --api "http://$CENTRAL_HOST:$API_PORT"
              "${REGISTRY_ARGS[@]}" "$@")
  if [ -t 0 ] && [ -t 1 ]; then
    creds_run rw "" "${args[@]}" || rc=$?   # terminal directo: la frase se pide sin eco (docker run -it)
  elif [ -t 0 ]; then
    # Salida redirigida (p. ej. a un log): la frase se lee aquí sin eco y se pasa por la entrada estándar
    local phrase=""
    read -rsp "[lab] Frase de recuperación del equipo (no se mostrará): " phrase; echo >&2
    printf '%s\n' "$phrase" | creds_run rw "" "${args[@]}" || rc=$?
    phrase=""
  elif [ -n "${WM_RECOVERY_PASSPHRASE:-}" ]; then
    printf '%s\n' "$WM_RECOVERY_PASSPHRASE" | creds_run rw "" "${args[@]}" || rc=$?
  else
    say "ERROR: para recuperar estaciones hace falta un terminal (la frase se pide sin mostrarla)."
    return 1
  fi
  [ "$rc" -eq 0 ] || [ "$rc" -eq 3 ] || case "$rc" in
    2) say "Frase de recuperación incorrecta: no se ha modificado nada." ;;
    4) say "WM_Registry no accesible: no se ha podido recuperar nada (./deploy/lab.sh check pc2)." ;;
    6) say "La recuperación por frase no está configurada en WM_Registry (README: 'Frase de recuperación')." ;;
    7) say "Demasiados intentos fallidos: espere unos minutos y repita." ;;
  esac
  return "$rc"
}

cmd_recover() {
  local ids="" extra=() a
  while [ $# -gt 0 ]; do
    a="$1"
    case "$a" in
      --ws) [ $# -ge 2 ] || die "--ws necesita un número"; check_count "$2" "$MAX_WS" --ws; ids="$(seq -f 'WS-%02g' -s, 1 "$((10#$2))")"; shift ;;
      --transferir) extra+=(--transferir) ;;
      --todas) extra+=(--todas) ;;
      WS-*|ws-*|ws[0-9]*) ids="$a" ;;
      *) die "uso: ./deploy/lab.sh recover [--ws N | WS-01,WS-03] [--transferir]" ;;
    esac
    shift
  done
  [ -n "$ids" ] || ids="$(seq -f 'WS-%02g' -s, 1 "$MAX_WS")"
  need_docker recover
  ensure_image
  verify_certs >/dev/null || die "certificados ausentes o no autorizados: ejecute ./deploy/lab.sh setup pc2"
  local rc=0; creds_recover "$ids" ${extra[@]+"${extra[@]}"} || rc=$?
  [ "$rc" -eq 0 ] && say "Listo. Siguiente paso: ./deploy/lab.sh pc2 up --ws N (los Monitores en marcha adoptan la credencial nueva solos)."
  return "$rc"
}

declare -A CRED_STATE=()
creds_classify() {  # $1 = WS-01,WS-02...: rellena CRED_STATE con el estado real (activa las de reserva vigentes)
  local ws st
  CRED_STATE=()
  while read -r ws st; do
    [[ "$ws" =~ ^WS-[0-9]{2}$ ]] && CRED_STATE["$ws"]="$st"
  done < <(creds_run rw "" status --data /data --ws "$1" --activar-reserva ${REGISTRY_ARGS[@]+"${REGISTRY_ARGS[@]}"} 2>/dev/null)
}

creds_list() {  # $1.. = estados: WS-NN (ordenadas) cuyo estado es alguno de ellos
  local ws want
  for ws in $(printf '%s\n' "${!CRED_STATE[@]}" | sort -V); do
    for want in "$@"; do [ "${CRED_STATE[$ws]}" = "$want" ] && echo "$ws"; done
  done
}

creds_preflight() {  # antes de arrancar Monitores: $@ = WS-NN que se van a arrancar (las ya en marcha no se tocan)
  [ $# -gt 0 ] || return 0
  local ws ids todo=() activated free stale registered inactive unknown problems
  for ws in "$@"; do [ "$(state_of "$(short_of "$ws")-m")" = running ] || todo+=("$ws"); done
  [ ${#todo[@]} -gt 0 ] || return 0
  ids="$(IFS=,; echo "${todo[*]}")"
  registry_args
  creds_classify "$ids"
  activated="$(creds_list ACTIVADA | xargs)"
  [ -n "$activated" ] && say "Credenciales activadas desde la reserva local: $activated"
  free="$(creds_list FALTA_LIBRE LIBRE | xargs)"
  [ -n "$free" ] && say "No registradas en WM_Registry (se registrarán al arrancar, como estaciones nuevas): $free"
  stale="$(creds_list NO_VIGENTE | xargs)"; registered="$(creds_list FALTA_REGISTRADA | xargs)"
  inactive="$(creds_list INACTIVA | xargs)"; unknown="$(creds_list FALTA_DESCONOCIDO SIN_COMPROBAR | xargs)"
  problems="$(echo $stale $registered $inactive)"
  if [ -n "$problems" ] || [ -n "$(creds_list FALTA_DESCONOCIDO | xargs)" ]; then
    local why="Credenciales que impiden autenticarse:"
    [ -n "$stale" ] && why+=" NO vigentes (renovadas después en otro PC): $stale;"
    [ -n "$registered" ] && why+=" registradas en WM_Registry pero sin credencial en este PC: $registered;"
    [ -n "$inactive" ] && why+=" inactivas en WM_Registry: $inactive;"
    [ -n "$(creds_list FALTA_DESCONOCIDO | xargs)" ] && why+=" sin credencial y WM_Registry no accesible: $(creds_list FALTA_DESCONOCIDO | xargs);"
    local fixed=1
    if [ -n "$stale$registered" ] && recovery_enabled; then
      say "${why%;}."
      say "Se recuperan con la frase de recuperación del equipo:"
      creds_recover "$(echo $stale $registered | tr ' ' ',')" && fixed=0 || { [ $? -eq 3 ] && fixed=0; }
    elif creds_offer_restore "${why%;}" --solo "$ids"; then
      fixed=0
    fi
    if [ "$fixed" -eq 0 ]; then
      creds_classify "$ids"   # se repite la comprobación con lo recuperado/restaurado
      stale="$(creds_list NO_VIGENTE | xargs)"; registered="$(creds_list FALTA_REGISTRADA | xargs)"
      inactive="$(creds_list INACTIVA | xargs)"; unknown="$(creds_list FALTA_DESCONOCIDO SIN_COMPROBAR | xargs)"
    fi
  fi
  # Rechazo seguro: estas WS no se arrancan (ni su Engine). Las demás siguen con normalidad.
  for ws in $stale; do BLOCKED_WS["$ws"]="su credencial NO es la vigente en WM_Registry (se renovó o transfirió en otro PC). Recupérela con la frase del equipo: ./deploy/lab.sh recover $ws"; done
  for ws in $registered; do BLOCKED_WS["$ws"]="registrada en WM_Registry y sin credencial en este PC. Recupérela con la frase del equipo: ./deploy/lab.sh recover $ws"; done
  for ws in $inactive; do BLOCKED_WS["$ws"]="figura inactiva en WM_Registry"; done
  [ -n "$unknown" ] && say "AVISO: WM_Registry no accesible: no se ha podido comprobar la credencial de $unknown. Se arrancan y el resumen dirá si se autentican."
  return 0
}

creds_backup() {  # $1 = carpeta ("" = por defecto); $2.. = opciones. Nunca sobrescribe una copia existente
  local dir="${1:-$CREDS_DEFAULT_DIR}" out running rc=0; shift
  running="$(running_monitors)"
  [ -z "$running" ] || { say "ERROR: hay Monitores en marcha (${running}): podrían renovar su credencial durante la copia. Deténgalos con ./deploy/lab.sh pc2 stop y repita."; return 1; }
  mkdir -p "$dir" || { say "ERROR: no se puede crear la carpeta de destino $dir"; return 1; }
  dir="$(cd "$dir" && pwd -P)"
  inside_repo "$dir" && { say "ERROR: la copia no puede guardarse dentro del repositorio ($dir): use una carpeta personal o un USB"; return 1; }
  chmod 700 "$dir" 2>/dev/null || true
  registry_args
  if [ ${#REGISTRY_ARGS[@]} -eq 0 ] && [[ " $* " != *" --sin-comprobar "* ]]; then
    say "ERROR: falta el certificado autorizado de WM_Registry para comprobar las credenciales: ./deploy/lab.sh setup pc2"; return 1
  fi
  out="wm_credenciales_$(date +%Y%m%d-%H%M%S).wmcred"
  [ -e "$dir/$out" ] && out="wm_credenciales_$(date +%Y%m%d-%H%M%S)-$$.wmcred"
  [ -e "$dir/$out" ] && { say "ERROR: ya existe $dir/$out; no se sobrescribe."; return 1; }
  creds_run ro "$dir:/out" backup --data /data --out "/out/$out" --owner "$(id -u):$(id -g)" \
    ${REGISTRY_ARGS[@]+"${REGISTRY_ARGS[@]}"} "$@" || return $?
  echo
  say "================================================================================"
  say " COPIA LISTA PARA SUBIR A GOOGLE DRIVE:"
  say "   $dir/$out"
  say " Súbala manualmente y borre de Drive las copias anteriores para no confundirlas."
  say " La contraseña no se guarda en ningún sitio: sin ella la copia no se puede restaurar."
  say "================================================================================"
}

offer_session_backup() {  # tras 'pc2 stop|down': si ya no queda ningún Monitor en marcha, ofrece la copia cifrada
  [ -z "$(running_monitors)" ] || return 0
  if recovery_enabled; then
    say "Fin de sesión: no hace falta copiar credenciales (se recuperan con la frase del equipo en el próximo PC)."
    return 0
  fi
  local have ans
  have="$(creds_run ro "" status --data /data --ws "$(seq -f 'WS-%02g' -s, 1 "$MAX_WS")" 2>/dev/null | grep -cE ' (OK|RESERVA)$' || true)"
  [ "${have:-0}" -gt 0 ] || return 0
  if ! [ -t 0 ]; then
    say "Fin de sesión: haga la copia cifrada de las credenciales con ./deploy/lab.sh creds backup y súbala a Drive."
    return 0
  fi
  echo
  say "Todos los Monitores están detenidos: es el momento de guardar las credenciales ($have en este PC),"
  say "porque las copias anteriores dejan de servir para las WS que se han renovado en esta sesión."
  read -rp "[lab] ¿Crear ahora la copia cifrada (pide una contraseña; se guarda en $CREDS_DEFAULT_DIR)? [S/n] " ans || ans=n
  case "$ans" in
    n|N|no|NO) say "Copia no creada. Hágala antes de cambiar de PC: ./deploy/lab.sh creds backup" ;;
    *) ensure_image; creds_backup "" || say "AVISO: la copia no se ha creado (ver mensajes anteriores). Los Monitores siguen detenidos." ;;
  esac
  return 0
}

cmd_creds() {
  local action="${1:-}" target="" dir base out extra=() ws=""
  shift || true
  while [ $# -gt 0 ]; do
    case "$1" in
      --ws) [ $# -ge 2 ] || die "--ws necesita un número"; check_count "$2" "$MAX_WS" --ws; ws=$((10#$2)); shift 2 ;;
      --solo|--sustituir) [ $# -ge 2 ] || die "$1 necesita una lista de estaciones (p. ej. WS-01,WS-07)"; extra+=("$1" "$2"); shift 2 ;;
      --excluir-no-vigentes|--sin-comprobar) extra+=("$1"); shift ;;
      -*) die "opción no reconocida: $1" ;;
      *) [ -z "$target" ] || die "sobra el argumento '$1'"; target="$1"; shift ;;
    esac
  done
  case "$action" in
    backup|verify|restore|status) ;;
    *) die "uso: ./deploy/lab.sh creds backup [DIR] | restore FICHERO [--solo WS-01,WS-07] | verify FICHERO | status [--ws N]" ;;
  esac
  need_docker creds "$action"
  ensure_image
  case "$action" in
    status)
      [ -n "$ws" ] || { load_counts pc2; ws="$WS_N"; }
      say "Credenciales para WS-01..WS-$(printf %02d "$ws"):"
      # shellcheck disable=SC2046
      creds_preflight $(seq -f 'WS-%02g' 1 "$ws")
      registry_args
      creds_run ro "" status --data /data --ws "$(seq -f 'WS-%02g' -s, 1 "$ws")" ${REGISTRY_ARGS[@]+"${REGISTRY_ARGS[@]}"} |
        sed -e 's/ OK$/: credencial lista (vigente en WM_Registry)/' -e 's/ RESERVA$/: en reserva/' -e 's/ ACTIVADA$/: activada desde la reserva/' \
            -e 's/ NO_VIGENTE$/: NO VIGENTE (renovada en otro PC: restaure la copia más reciente)/' \
            -e 's/ LIBRE$/: no registrada (se registrará al arrancar)/' -e 's/ INACTIVA$/: INACTIVA en WM_Registry/' \
            -e 's/ SIN_COMPROBAR$/: presente (WM_Registry no accesible: sin comprobar)/' \
            -e 's/ FALTA_REGISTRADA$/: FALTA (registrada en WM_Registry)/' \
            -e 's/ FALTA_LIBRE$/: sin credencial (se registrará al arrancar)/' -e 's/ FALTA_DESCONOCIDO$/: FALTA (WM_Registry no accesible)/' -e 's/^/    /' ;;
    backup)
      creds_backup "$target" ${extra[@]+"${extra[@]}"} || exit $? ;;
    verify|restore)
      [ -n "$target" ] || die "indique el fichero de la copia: ./deploy/lab.sh creds $action FICHERO"
      [ -f "$target" ] || die "no existe el fichero $target"
      if [ "$action" = verify ]; then
        dir="$(cd "$(dirname "$target")" && pwd -P)"; base="$(basename "$target")"
        registry_args
        creds_run ro "$dir:/in:ro" verify --file "/in/$base" --data /data ${REGISTRY_ARGS[@]+"${REGISTRY_ARGS[@]}"} || exit $?
      else
        creds_restore_file "$target" ${extra[@]+"${extra[@]}"} || exit $?
        say "Credenciales listas. Siguiente paso: ./deploy/lab.sh pc2 up --ws N (N = estaciones de la sesión)"
      fi ;;
  esac
}

# ------------------------------------------------------------------------------
case "${1:-}" in
  creds)  shift; cmd_creds "$@" ;;
  recover) shift; cmd_recover "$@" ;;
  setup)  shift; cmd_setup "$@" ;;
  check)  shift; cmd_check "$@" ;;
  pc1|pc2) cmd_pc "$@" ;;
  logs)   shift; cmd_logs "$@" ;;
  attach) shift; cmd_attach "$@" ;;
  ""|-h|--help|help) usage ;;
  *) usage; exit 1 ;;
esac
