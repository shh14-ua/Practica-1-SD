#!/usr/bin/env bash
# ==============================================================================
# Despliegue automatizado de WaterManagement Release 2 en los PCs del laboratorio.
#
#   PC 1: WM_W (OpenWeather real) + operarios WM_FO   |   PC 2: estaciones WM_WS_M + WM_WS_E
#
# Uso:
#   ./deploy/lab.sh setup pc1|pc2 [--replace-certs]   Prepara imagen, secretos (pc1) y certificados (pc2)
#   ./deploy/lab.sh check pc1|pc2                     Comprueba Central, Registry, API_Central y Kafka
#   ./deploy/lab.sh pc1|pc2 up                        Comprueba y arranca todos los componentes del PC
#   ./deploy/lab.sh pc1|pc2 start|stop|restart [c..]  Uno o varios componentes (sin nombre: todos)
#   ./deploy/lab.sh pc1|pc2 status                    Estado de los contenedores del PC
#   ./deploy/lab.sh pc1|pc2 down                      Detiene y elimina los contenedores (NO borra data/)
#   ./deploy/lab.sh pc1|pc2 terminals                 Abre un terminal por componente (gnome-terminal)
#   ./deploy/lab.sh attach <componente>               Menú del componente (salir sin pararlo: Ctrl-P Ctrl-Q)
#
# Componentes: PC 1 -> wm-w, fo01, fo02 ...   PC 2 -> ws01-m, ws01-e, ws02-m, ws02-e ...
# Configuración: deploy/lab.conf (sin secretos) y, opcional, deploy/lab.local.conf (no versionado).
# Los componentes se lanzan con ./docker_run.sh (WM_CONTAINER_NAME => contenedor con nombre fijo).
# ==============================================================================
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT" || exit 1
IMAGE="wm_app"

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
CERT_DIR="$ROOT/data/certs"

# ------------------------------------------------------------------------------
# Utilidades
# ------------------------------------------------------------------------------
need_docker() {
  docker info >/dev/null 2>&1 || die "no se puede usar Docker (¿está arrancado? ¿su usuario pertenece al grupo docker?). Pruebe: sudo ./deploy/lab.sh $*"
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
    if ! git diff --quiet -- deploy/lab.conf 2>/dev/null; then
      say "AVISO: deploy/lab.conf tiene cambios locales sin versionar. Para que 'git pull' no los"
      say "       sustituya ni falle, páselos a deploy/lab.local.conf y restaure lab.conf (git checkout deploy/lab.conf)."
    fi
  fi
}

container_of() { echo "wm_${1//-/_}"; }   # ws01-m -> wm_ws01_m

ws_index() {  # ws01 -> índice en WS_IDS
  local i
  for i in "${!WS_IDS[@]}"; do
    [ "$(echo "${WS_IDS[$i]}" | tr 'A-Z' 'a-z' | tr -d '-')" = "$1" ] && { echo "$i"; return 0; }
  done
  return 1
}

fo_index() {
  local i
  for i in "${!FO_IDS[@]}"; do
    [ "$(echo "${FO_IDS[$i]}" | tr 'A-Z' 'a-z' | tr -d '-')" = "$1" ] && { echo "$i"; return 0; }
  done
  return 1
}

components_of() {  # orden de arranque
  local id short
  case "$1" in
    pc1) echo "wm-w"; for id in "${FO_IDS[@]}"; do echo "$(echo "$id" | tr 'A-Z' 'a-z' | tr -d '-')"; done ;;
    pc2) for id in "${WS_IDS[@]}"; do short="$(echo "$id" | tr 'A-Z' 'a-z' | tr -d '-')"; echo "$short-m"; echo "$short-e"; done ;;
  esac
}

pc_of() {
  case "$1" in
    wm-w|fo*) echo pc1 ;;
    ws*-m|ws*-e) echo pc2 ;;
    *) return 1 ;;
  esac
}

state_of() { docker inspect -f '{{.State.Status}}' "$(container_of "$1")" 2>/dev/null || true; }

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
  local pc="${1:-}" replace=""
  [[ "$pc" =~ ^pc[12]$ ]] || die "uso: ./deploy/lab.sh setup pc1|pc2 [--replace-certs]"
  [ "${2:-}" = "--replace-certs" ] && replace="--replace"
  need_docker setup "$pc"
  warn_local_changes
  ensure_image build
  if [ "$pc" = "pc1" ]; then
    ensure_weather_token
    ensure_openweather_key
    [ -f "WM_W/$WM_W_CITIES_FILE" ] || die "no existe WM_W/$WM_W_CITIES_FILE"
    say "Ciudades de WM_W: WM_W/$WM_W_CITIES_FILE"
  else
    say "Certificados públicos de AWS (descarga del propio servicio y verificación de la huella SHA-256):"
    local rc=0
    helper fetch-cert central_cert.pem "$CENTRAL_HOST" "$CENTRAL_TLS_PORT" "$CENTRAL_CERT_SHA256" /certs $replace || rc=$?
    helper fetch-cert registry_cert.pem "$CENTRAL_HOST" "$REGISTRY_PORT" "$REGISTRY_CERT_SHA256" /certs $replace || rc=$?
    [ "$rc" -eq 0 ] || die "certificados no preparados (ver mensajes anteriores)."
  fi
  say "Preparación de $pc completada. Siguiente paso: ./deploy/lab.sh $pc up"
}

cmd_check() {
  local pc="${1:-}" fail=0
  [[ "$pc" =~ ^pc[12]$ ]] || die "uso: ./deploy/lab.sh check pc1|pc2"
  need_docker check "$pc"
  warn_local_changes
  ensure_image
  say "Comprobaciones de $pc:"
  if [ "$pc" = "pc2" ]; then
    helper verify-cert /certs/central_cert.pem "$CENTRAL_CERT_SHA256" "$CENTRAL_HOST" || fail=1
    helper verify-cert /certs/registry_cert.pem "$REGISTRY_CERT_SHA256" "$CENTRAL_HOST" || fail=1
    if [ "$fail" -eq 0 ]; then
      helper check-tls "$CENTRAL_HOST" "$CENTRAL_TLS_PORT" /certs/central_cert.pem || fail=1
      helper check-https "https://$CENTRAL_HOST:$REGISTRY_PORT/api/stations" /certs/registry_cert.pem "$CENTRAL_HOST" || fail=1
    fi
  else
    if env_has WM_WEATHER_TOKEN || [ -n "${WM_WEATHER_TOKEN:-}" ]; then echo "  WM_WEATHER_TOKEN: configurado"; else echo "  WM_WEATHER_TOKEN: FALTA (./deploy/lab.sh setup pc1)"; fail=1; fi
    if { [ -f WM_W/api_key.txt ] && grep -qvE '^\s*(#|$)' WM_W/api_key.txt; } || env_has OPENWEATHER_API_KEY; then
      echo "  Clave de OpenWeather: configurada"; else echo "  Clave de OpenWeather: FALTA (./deploy/lab.sh setup pc1)"; fail=1; fi
  fi
  helper check-http "http://$CENTRAL_HOST:$API_PORT/api/status" || fail=1
  helper check-kafka "$KAFKA_BOOTSTRAP" || fail=1
  if [ "$fail" -ne 0 ]; then
    say "Hay comprobaciones fallidas: no se arranca nada."
    return 1
  fi
  say "Todas las comprobaciones de $pc son correctas."
}

# ------------------------------------------------------------------------------
# Componentes
# ------------------------------------------------------------------------------
create_component() {  # lanza el componente con docker_run.sh en un contenedor con nombre fijo
  local comp="$1" name idx id
  name="$(container_of "$comp")"
  case "$comp" in
    wm-w)
      WM_CONTAINER_NAME="$name" ./docker_run.sh weather "http://$CENTRAL_HOST:$API_PORT" --cities "$WM_W_CITIES_FILE" >/dev/null ;;
    fo*)
      idx="$(fo_index "$comp")" || die "componente desconocido: $comp"
      WM_CONTAINER_NAME="$name" ./docker_run.sh fo "$KAFKA_BOOTSTRAP" "${FO_IDS[$idx]}" >/dev/null ;;
    ws*-m)
      idx="$(ws_index "${comp%-m}")" || die "componente desconocido: $comp"
      WM_CONTAINER_NAME="$name" ./docker_run.sh monitor "${WS_PORTS[$idx]}" "$CENTRAL_HOST:$CENTRAL_TLS_PORT" "${WS_IDS[$idx]}" \
        --loc "${WS_LOCS[$idx]}" --registry "https://$CENTRAL_HOST:$REGISTRY_PORT" \
        --registry-ca /data/certs/registry_cert.pem --central-ca /data/certs/central_cert.pem >/dev/null ;;
    ws*-e)
      idx="$(ws_index "${comp%-e}")" || die "componente desconocido: $comp"
      WM_CONTAINER_NAME="$name" ./docker_run.sh engine "$KAFKA_BOOTSTRAP" "localhost:${WS_PORTS[$idx]}" >/dev/null ;;
    *) die "componente desconocido: $comp" ;;
  esac
}

start_component() {
  local comp="$1" name state
  name="$(container_of "$comp")"
  state="$(state_of "$comp")"
  case "$state" in
    running)   say "$comp ($name): ya en marcha, no se duplica." ;;
    exited|created)
      docker start "$name" >/dev/null && say "$comp ($name): reanudado (mismo contenedor y mismos datos)." ;;
    "")
      if [[ "$comp" == ws*-m ]]; then
        helper verify-cert /certs/central_cert.pem "$CENTRAL_CERT_SHA256" "$CENTRAL_HOST" >/dev/null &&
        helper verify-cert /certs/registry_cert.pem "$REGISTRY_CERT_SHA256" "$CENTRAL_HOST" >/dev/null ||
          die "certificados ausentes o no autorizados: ejecute ./deploy/lab.sh setup pc2"
      fi
      create_component "$comp" && say "$comp ($name): creado y arrancado." ;;
    *) say "$comp ($name): estado '$state'; revíselo con 'docker ps -a'." ;;
  esac
}

wait_monitor_auth() {  # el Engine se arranca cuando su Monitor ya está autenticado (máx. 30 s)
  local name i
  name="$(container_of "$1")"
  for i in $(seq 1 30); do
    # (sin tubería con grep -q: con pipefail, el SIGPIPE del productor daría un falso negativo)
    grep -q "Autenticado en Central" <<< "$(docker logs "$name" 2>&1)" && { say "$1: autenticado en Central."; return 0; }
    sleep 1
  done
  say "AVISO: $1 no se ha autenticado aún en 30 s (revise con: ./deploy/lab.sh attach $1). El Engine reintentará."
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

check_components() {  # valida que los componentes pedidos pertenecen al PC
  local pc="$1"; shift
  local c
  for c in "$@"; do
    [ "$(pc_of "$c" 2>/dev/null)" = "$pc" ] || die "'$c' no es un componente de $pc (componentes: $(components_of "$pc" | tr '\n' ' '))"
    grep -qx -- "$c" <<< "$(components_of "$pc")" || die "'$c' no está en deploy/lab.conf (componentes: $(components_of "$pc" | tr '\n' ' '))"
  done
}

cmd_pc() {
  local pc="$1" action="${2:-}"
  shift; [ $# -gt 0 ] && shift
  local comps c
  need_docker "$pc" "$action"
  case "$action" in
    up)
      ensure_image
      cmd_check "$pc" || exit 1
      for c in $(components_of "$pc"); do
        start_component "$c"
        [[ "$c" == ws*-m ]] && wait_monitor_auth "$c"
      done
      say "Componentes de $pc en marcha. Menús: ./deploy/lab.sh attach <componente> (salir: Ctrl-P Ctrl-Q)"
      cmd_status "$pc" ;;
    start|stop|restart)
      if [ $# -gt 0 ]; then check_components "$pc" "$@"; comps="$*"; else comps="$(components_of "$pc")"; fi
      [ "$action" = "start" ] && ensure_image
      for c in $comps; do
        case "$action" in
          start)   start_component "$c" ;;
          stop)    stop_component "$c" ;;
          restart) stop_component "$c"; start_component "$c" ;;
        esac
      done ;;
    status) cmd_status "$pc" ;;
    down)
      for c in $(components_of "$pc"); do
        local name; name="$(container_of "$c")"
        if [ -n "$(state_of "$c")" ]; then
          docker rm -f "$name" >/dev/null && say "$c ($name): contenedor eliminado."
        fi
      done
      say "Datos persistentes conservados en data/ (certificados, credenciales y estado de los Engine)." ;;
    terminals) cmd_terminals "$pc" ;;
    *) usage; exit 1 ;;
  esac
}

cmd_status() {
  local c name state
  printf "%-8s %-14s %s\n" "COMPON." "CONTENEDOR" "ESTADO"
  for c in $(components_of "$1"); do
    name="$(container_of "$c")"
    state="$(docker ps -a --filter "name=^${name}\$" --format '{{.Status}}')"
    printf "%-8s %-14s %s\n" "$c" "$name" "${state:-no creado}"
  done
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

cmd_terminals() {
  local pc="$1" c
  if ! command -v gnome-terminal >/dev/null 2>&1; then
    say "gnome-terminal no está disponible. Abra un terminal por componente y ejecute:"
    for c in $(components_of "$pc"); do echo "    ./deploy/lab.sh attach $c"; done
    return 0
  fi
  for c in $(components_of "$pc"); do
    gnome-terminal --title="WaterManagement $c" -- bash -c "cd '$ROOT' && ./deploy/lab.sh attach $c; echo; read -rp 'Pulse Intro para cerrar...'" >/dev/null 2>&1 &
    say "Terminal abierto para $c"
  done
}

usage() { sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'; }

# ------------------------------------------------------------------------------
case "${1:-}" in
  setup)  shift; cmd_setup "$@" ;;
  check)  shift; cmd_check "$@" ;;
  pc1|pc2) cmd_pc "$@" ;;
  attach) shift; cmd_attach "$@" ;;
  ""|-h|--help|help) usage ;;
  *) usage; exit 1 ;;
esac
