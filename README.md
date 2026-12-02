# WaterManagement Network — Release 2

**Práctica no guiada: Seguridad y API Rest — Sistemas Distribuidos · Curso 2026/2027**
**Autoras:** Sofía Herrmann Herrero y Katia Hanis

Sistema distribuido de gestión, supervisión y seguridad del riego en parques y zonas verdes urbanas (SOA). Esta segunda fase (Release 2) amplía el sistema base incorporando:
1. **API REST propia (API_Central)** expuesta desde el backend y consumida por el módulo Web Front y la oficina meteorológica.
2. **Nuevo módulo meteorológico (WM_W - Weather Control Office)** que consulta la API externa de OpenWeather cada 4 segundos para suspender riegos en caso de lluvia o heladas (< 0 ºC).
3. **Nuevo módulo de registro seguro (WM_Registry)** que gestiona altas, bajas y credenciales de acceso para las estaciones de riego a través de un canal seguro HTTPS/SSL.
4. **Módulo Web Front (Node.js)** que visualiza el cuadro de monitorización interactivo en tiempo real desde cualquier navegador.
5. **Tres pilares de seguridad:**
   - **Autenticación segura:** Canal cifrado HTTPS/SSL para la comunicación con `WM_Registry` y verificación obligatoria de credenciales en `WM_Central`. La autenticación de las WS en Central y la entrega de la clave simétrica viajan por un canal TLS (certificado propio de Central validado por el Monitor).
   - **Cifrado simétrico de datos:** Clave simétrica única por estación otorgada por Central para evitar ataques Man-In-The-Middle (MITM), con soporte de revocación y restauración de claves ante supuesta vulnerabilidad. Todos los mensajes entre Central y la estación van cifrados y autenticados con Fernet (AES-128-CBC + HMAC-SHA256): por socket con el Monitor y por Kafka (`ws_commands` y `ws_events`) con el Engine.
   - **Auditoría estructurada:** Registro detallado de eventos de seguridad (fecha/hora, IP de origen, entidad, acción y descripción).

---

## Arquitectura del Sistema (Release 2)

```text
                             ┌───────────────────────────────────────┐
                             │             Browser (Web)             │
                             └───────────────────┬───────────────────┘
                                                 │ HTTP Request
                                     ┌───────────▼───────────┐
                                     │      Front (Node)     │
                                     └───────────┬───────────┘
                                                 │ REST API
┌─────────────────────────┐          ┌───────────▼────────────────────────────────────────┐
│  Weather Office (WM_W)  ├─────────►│                 API_CENTRAL                        │
│ (OpenWeather API cada 4s│ REST API │          WM_Central (Core System)                  │
└─────────────────────────┘          │          SQLite (central.db + audit)               │
                                     └───────────┬───────────────────────┬────────────────┘
                                                 │ Sockets (Cifrado AES) │ Kafka
                                                 │                       │
      ┌──────────────────────┐         ┌─────────▼──────┐                │     ┌─────────────────┐
      │     WM_Registry      │◄────────┤ WM_WS_M        │                ├────►│ WM_FO           │
      │  (HTTPS REST API)    │  HTTPS  │ Monitor        │                │     │ Operarios       │
      └──────────────────────┘         └─────────┬──────┘                │     └─────────────────┘
                                                 │ TCP Sockets           │
                                       ┌─────────▼──────┐                │
                                       │ WM_WS_E        │◄───────────────┘
                                       │ Engine         │   Kafka: ws_commands & ws_events
                                       └────────────────┘
```

---

## Componentes y Módulos

- **WM_Central & API_Central:**
  Coordina el sistema, valida credenciales de `WM_Registry`, expone la API REST para el Front y para `WM_W`, entrega la clave simétrica única por estación, ejecuta la revocación/restauración de claves y mantiene el registro estructurado de auditoría en SQLite (`audit_log`) y fichero `audit.log`.

- **WM_Registry (Registro Seguro HTTPS):**
  Servidor HTTPS sobre puerto `5500` con certificados SSL. Ofrece endpoints REST (`/api/stations`, `/api/verify`) para que las estaciones se den de alta y obtengan de forma segura su credencial de acceso (`CRED-...`). Sin este paso, Central deniega la autenticación.

- **Weather Control Office (WM_W):**
  Supervisa cada 4 segundos el clima de las ciudades de las estaciones conectándose a OpenWeather (`https://api.openweathermap.org/`). Si la temperatura baja de 0 ºC o hay lluvia, notifica a Central vía `API_Central` (`PUT /api/weather/{ws}`; la cancelación, con `DELETE /api/weather/{ws}/alert`). Central detiene el riego suavemente y la pasa a "FUERA DE SERVICIO". Cuando el clima vuelve a ser favorable, notifica la cancelación y la estación se restaura automáticamente. Incluye menú interactivo y fichero `ciudades.json` para cambiar ubicaciones en tiempo real sin reiniciar el sistema (conforme a los requisitos de evaluación).

- **Front (Node.js Web Dashboard):**
  Servidor Node.js ligero que consume `API_Central` y muestra el cuadro de mandos interactivo:
  - Estados de las WS con los colores oficiales de la especificación (Verde = Disponible, Verde parpadeante = Regando, Rojo = Fuga, Naranja = Fuera de Servicio, Gris = Desconectada).
  - Estado de las claves de seguridad simétricas y botón para **"Restaurar / Revocar Claves"**.
  - Alertas climáticas de `WM_W` y temperatura actual por ciudad.
  - Registro de auditoría en vivo.
  - Histórico de transacciones de riego en SQLite.

- **WM_WS_M (Monitor):**
  Se conecta a `WM_Registry` vía HTTPS para obtener sus credenciales, se autentica en `WM_Central` por un canal TLS (valida el certificado de Central y su nombre de host) y recibe su clave simétrica única. Cifra simétricamente todas sus comunicaciones con Central. Si Central revoca sus claves, la estación queda FUERA DE SERVICIO y el Monitor no vuelve a autenticarse hasta que se usa la opción de menú `k` (o `a`).

- **WM_WS_E (Engine):**
  Simula electroválvula y caudalímetro, recibe la clave simétrica del monitor, ejecuta riegos y publica telemetría. Si recibe orden de parada meteorológica mientras riega, el riego finaliza con normalidad y posteriormente pasa a modo "fuera de servicio".

- **WM_FO (Field Operator):**
  Mantiene la funcionalidad de la entrega anterior para solicitar riegos de forma interactiva o por lotes (`operaciones.txt`).

---

## Estructura del Repositorio

```text
Practica-1-SD/
├── WM_Central/
│   ├── WM_Central.py           # Núcleo Central, servidor de sockets TLS y API_Central REST
│   ├── dashboard.html          # Panel web integrado de respaldo
│   └── certs/                  # Certificado TLS de Central (se genera al arrancar; la clave no se versiona)
├── WM_Registry/
│   ├── WM_Registry.py          # API REST HTTPS de registro y credenciales
│   └── certs/                  # Certificado X.509 y clave RSA-2048 (se generan al arrancar; no se versionan)
├── WM_W/
│   ├── WM_W.py                 # Weather Control Office (OpenWeather + Simulación)
│   └── ciudades.json           # Ubicaciones de las WS editables en caliente
├── front/
│   ├── package.json
│   ├── server.js               # Servidor Web Node.js
│   └── public/
│       └── index.html          # Dashboard Web moderno y responsivo
├── WM_WS/
│   ├── WM_WS_M.py              # Monitor (HTTPS con Registry, sockets cifrados con Central)
│   └── WM_WS_E.py              # Engine (actuador, sensor, telemetría Kafka)
├── WM_FO/
│   ├── WM_FO.py                # Operarios de campo
│   └── operaciones.txt
├── common.py                   # Protocolos de sockets, Kafka y utilidades
├── wm_crypto.py                # Módulo criptográfico (clave simétrica, cifrado Fernet, mensajes Kafka, certificados)
├── test_release2.py            # Suite de pruebas automatizadas de integración
├── docker-compose.yml          # Despliegue completo de servicios Cloud
├── Dockerfile
└── requirements.txt
```

---

## Guía de Despliegue (Distribución según Enunciado)

El enunciado establece el siguiente esquema mixto de distribución:

### 1. Sistemas en Cloud (Railway / AWS Labs / Docker)
Incluye `WM_Central`, `API_Central`, `BD SQLite`, `KAFKA`, `Front (Web)` y `WM_Registry`.

**Paso 1.0 — Secretos del despliegue (obligatorio):**
Los tokens de API_Central no tienen valores por defecto. Cree un fichero `.env` (no versionado) a partir de la plantilla y rellene cada valor con uno aleatorio propio:
```bash
cp .env.example .env
python3 -c "import secrets; print(secrets.token_urlsafe(24))"   # genere un valor para cada token
```
- `WM_ADMIN_TOKEN` y `WM_WEATHER_TOKEN` son obligatorios: si faltan, `docker compose`, `docker_run.sh` (modos `central` y `weather`) y `run_demo.sh` se niegan a arrancar con un mensaje de error. `WM_WEATHER_TOKEN` debe tener el mismo valor en la máquina Cloud y en el PC de WM_W.
- Los tres scripts leen `.env` automáticamente. Nunca se versionan `.env` ni `WM_W/api_key.txt` (están en `.gitignore` y `.dockerignore`).
- No reutilice valores publicados en versiones anteriores del repositorio.

**Paso 1.0b — Dirección pública (despliegue entre máquinas):**
En la máquina Cloud (p. ej. EC2 con Elastic IP) defina en `.env` la IP pública o el DNS con el que conectan los PCs de laboratorio:
```bash
KAFKA_PUBLIC_HOST=<IP_O_DNS_PUBLICO>   # dirección que Kafka anuncia a WM_FO y WM_WS_E
WM_REGISTRY_SAN=<IP_O_DNS_PUBLICO>     # incluida en el certificado HTTPS del Registry
WM_CENTRAL_SAN=<IP_O_DNS_PUBLICO>      # incluida en el certificado TLS de Central
```
- Kafka tiene dos *listeners*: `INTERNAL` (`kafka:19092`, solo para Central dentro de la red de Docker) y `EXTERNAL` (`:9092`), que anuncia `KAFKA_PUBLIC_HOST:9092`. Si no se define, anuncia `localhost` y solo funciona con todos los módulos en la misma máquina.
- Si la IP pública cambia (instancia sin Elastic IP), hay que actualizar las tres variables, recrear los contenedores y volver a copiar los certificados a los Monitores.
- Puertos a abrir en el cortafuegos (Security Group): `3000` (Front), `8080` (API_Central), `5000` (sockets TLS de los Monitores), `5500` (WM_Registry HTTPS) y `9092` (Kafka). Se recomienda limitar el origen a la red del laboratorio.
- La memoria de la JVM de Kafka está acotada (`KAFKA_HEAP_OPTS`, por defecto `-Xms256m -Xmx512m`) para que todo el núcleo quepa en una instancia pequeña.
- Kafka, WM_Registry, WM_Central y el Front tienen `restart: unless-stopped`: se relanzan si fallan o tras reiniciar la máquina, pero una parada manual (`docker compose stop <servicio>` o `docker kill`) se respeta, para poder simular la caída de un componente.

Para desplegar todo el núcleo con Docker Compose:
```bash
docker compose up -d --build
docker compose ps
```
O de forma manual por terminales:

**Paso 1.1 — Kafka:**
```bash
docker compose up -d kafka
```

**Paso 1.2 — WM_Registry (HTTPS REST API en puerto 5500):**
```bash
python WM_Registry/WM_Registry.py 5500 --san <HOST_O_IP_PUBLICA_DEL_REGISTRY>
```
- En el primer arranque genera `WM_Registry/certs/registry_cert.pem` y su clave privada (0600) y en los siguientes los reutiliza. Solo se regeneran si falta alguno, si no forman pareja o si se pide un nombre nuevo con `--san` (o `$WM_REGISTRY_SAN`).
- El certificado no se versiona: copie `registry_cert.pem` (nunca la clave) a los Monitores y a Central (`--registry-ca` / `$WM_REGISTRY_CA`).

**Paso 1.3 — WM_Central (Sockets TLS en 5000, API REST en 8080):**
```bash
python WM_Central/WM_Central.py 5000 localhost:9092 --web-port 8080 --san <HOST_O_IP_PUBLICA_DE_CENTRAL>
```
- El canal de sockets con los Monitores es TLS obligatorio: una conexión sin TLS se rechaza y queda en la auditoría como `TLS_FAILED`.
- Al arrancar se genera (si no existe) un certificado autofirmado RSA-2048 en `WM_Central/certs/central_cert.pem` y su clave privada `central_key.pem` (permisos 0600, excluida de Git). Rutas configurables con `--cert` y `--key`.
- `--san` (o `$WM_CENTRAL_SAN`) añade, separados por comas, los nombres DNS/IP con los que los Monitores contactan con Central (p. ej. el host público del despliegue cloud). Siempre se incluyen `localhost`, `central` y `127.0.0.1`. Si se añade un nombre nuevo, el certificado se regenera y hay que volver a copiarlo a los Monitores.
- Copie `central_cert.pem` (nunca la clave) a las máquinas de los Monitores.
- Secretos de API_Central (variables de entorno o fichero `.env` del despliegue, ver Paso 1.0; nunca en el repositorio):
  - `WM_ADMIN_TOKEN`: token de administración para las acciones de control por la API (regar, bloquear, activar, revocar claves, alta de WS). Solo las peticiones directas desde la propia máquina de Central están exentas; las que llegan a través del Front siempre lo requieren.
  - `WM_WEATHER_TOKEN`: secreto compartido con WM_W. Sin él configurado, Central rechaza todas las notificaciones climáticas.
- **Consola de Central en Docker:** `docker attach wm_central` conecta con el menú de Central (pulse Intro para ver el indicador `WM_Central>`). Para **desconectarse sin detener Central** use la secuencia **Ctrl-P Ctrl-Q**. Si el cliente de `docker attach` se cierra de otra forma (fin de entrada) o se pulsa Ctrl-C, Central **no se detiene**: lo indica en el log y la consola vuelve a funcionar en la siguiente conexión (si la entrada queda cerrada definitivamente, Central sigue en marcha sin menú, sin consumo de CPU). Para detener Central de forma intencionada: comando `q` con confirmación, o `docker stop wm_central` / `docker compose stop central`, que envía SIGTERM y produce una parada ordenada (código de salida 0).
- **API_Central independiente del núcleo:** el servidor HTTP corre bajo un supervisor. Desde la consola de Central (`docker attach wm_central` en Docker) el comando `api off` lo detiene de forma controlada (libera el puerto 8080; el núcleo, los sockets con los Monitores y los riegos por Kafka siguen funcionando, y el Front y WM_W muestran que API_Central no está disponible), `api on` lo recupera sin reiniciar Central y `api` muestra su estado. Una parada con `api off` nunca se relanza sola; una caída inesperada (el hilo HTTP termina con error o deja de aceptar conexiones) se relanza automáticamente. Se auditan `API_STOPPED`, `API_ERROR` y `API_RESTORED`.
- Central consulta cada 10 s a WM_Registry (`GET /api/stations` por HTTPS, validando su certificado con `$WM_REGISTRY_CA`) qué WS están dadas de alta, para mostrar su estado de registro.

**API_Central (REST):**

| Método y ruta | Acceso | Descripción |
|---|---|---|
| `GET /api/stations`, `GET /api/stations/{ws}` | Público | Estado de las WS: estado, activación, clave/token, revocación, registro en WM_Registry, clima |
| `GET /api/operators`, `GET /api/operators/{id}` | Público | Operarios FO con su estado (`REGANDO` / `EN_ESPERA`) y sus riegos en curso |
| `GET /api/waterings` | Público | Riegos en curso (regando o pendientes de confirmación del Engine) |
| `GET /api/status`, `/api/history`, `/api/audit`, `/api/weather` | Público | Panel completo (Front), histórico, auditoría y clima |
| `PUT /api/weather/{ws}` | WM_W (`X-Weather-Token`) | Estado climático actual de una WS (activa o cancela la alerta) |
| `DELETE /api/weather/{ws}/alert` | WM_W (`X-Weather-Token`) | Cancelación de la alerta climática |
| `POST /api/weather/alert` | WM_W (`X-Weather-Token`) | Compatibilidad: igual que el PUT, con `ws_id` en el cuerpo |
| `POST /api/action` | Administración (`X-Admin-Token`) | `start`, `block`, `activate`, `revoke_keys`, `register` |

Las respuestas son JSON con códigos coherentes: 400 (datos no válidos), 401/403 (sin autorización), 404 (recurso inexistente), 409 (acción no realizable en el estado actual) y 503 (notificaciones climáticas sin `WM_WEATHER_TOKEN` configurado).

**Auditoría (WM_Central):**
- Cada evento se guarda en SQLite (tabla `audit_log`, en la misma base de datos persistente de Central) y en el fichero `audit.log` situado junto a esa base de datos (configurable con `WM_AUDIT_LOG`). Al arrancar, Central recupera los últimos 100 eventos para API_Central y el Front. Si falla la escritura en SQLite o en el fichero, se avisa por consola y en el log de Central (sin el contenido del evento).
- Campos: fecha y hora ISO 8601 con zona horaria, entidad (WS, operario, WM_W o API), origen (IP), acción, descripción y detalles. Cada evento ocupa una sola línea.
- Eventos: autenticaciones (`AUTH_SUCCESS`, `AUTH_FAILED`, `TLS_FAILED`), claves (`KEY_REVOCATION`, `KEY_RENEWED`, `REJECTED_REVOKED`, `INTEGRITY_FAIL`), incidencias (`LEAK_ALERT`, `LEAK_INCIDENCE`, `FIXED_INCIDENCE`, `RESTORED`), cambio de situación de la WS (`STATUS_CHANGE`), bloqueos (`STATION_BLOCKED`, `STATION_ACTIVATED`), altas (`STATION_REGISTERED`), riegos (`WATERING_REQUEST`, `WATERING_TIMEOUT`), clima (`WEATHER_ALERT`, `WEATHER_NORMAL`) y errores (`API_AUTH_DENIED`, `WEATHER_AUTH_DENIED`, `API_ERROR`, `KAFKA_SEND_ERROR`, `KAFKA_REJECTED`, `KAFKA_CMD_NOT_SENT`). Los rechazos y errores repetitivos se registran como máximo una vez cada 30 s, indicando cuántos se omitieron.
- Origen: IP del Monitor de la WS (también para sus eventos por Kafka; `DESCONOCIDO` si no se conoce), IP declarada por el FO en sus peticiones (Kafka no permite verificarla), `CENTRAL` para la consola y, en API_Central, la IP del socket. `X-Forwarded-For` solo se acepta como IP del cliente si la petición llega de un proxy de confianza indicado en `WM_TRUSTED_PROXIES` (p. ej. la IP del Front); si no, se anota como no confiable.
- No se registran claves, credenciales ni tokens. Los Monitores y Engines identifican las claves y credenciales en sus logs solo por una huella SHA-256 corta.

**Paso 1.4 — Front (Web Dashboard en Node.js en puerto 3000):**
```bash
node front/server.js 3000 http://localhost:8080
```
El panel de control queda disponible en el navegador en `http://localhost:3000/`.
- El Front solo reenvía a API_Central las consultas y las acciones de control; nunca las notificaciones climáticas. Al ejecutar una acción pide el token de administración, que solo se guarda en la sesión del navegador.
- Si API_Central usa HTTPS con un certificado propio, indique su CA con `CENTRAL_API_CA=<ruta>`; el certificado siempre se verifica.

---

### 2. PC de Laboratorio 1 (Operarios y Clima)

**Paso 2.1 — Oficina Meteorológica (WM_W):**
```bash
WM_WEATHER_TOKEN=<secreto compartido con Central> python WM_W/WM_W.py http://<IP_CENTRAL>:8080
```
- Realiza consultas cada 4 segundos a OpenWeather y en cada ciclo envía a Central el estado climático actual de cada WS (`PUT /api/weather/{ws}`), aunque no cambie: así Central recupera las alertas si se reinicia. Al volver el clima favorable cancela la alerta (`DELETE /api/weather/{ws}/alert`).
- Sin `WM_WEATHER_TOKEN` no arranca. Como el secreto viaja en una cabecera, en el despliegue use una URL `https://` de API_Central cuando esté disponible (p. ej. la que proporciona Railway).
- Clave de OpenWeather: variable `OPENWEATHER_API_KEY`, opción `--key`, fichero `WM_W/api_key.txt` (o `--key-file`; no versionado ni copiado a la imagen Docker: `docker_run.sh weather` monta `WM_W/` como volumen) o comando `k` del menú (no se guarda ni aparece en los logs).
- Ciudades: comando `c <WS> <ciudad>` del menú o edición del fichero de ciudades (`--cities`, por defecto `WM_W/ciudades.json`); los cambios del fichero se aplican en el siguiente ciclo sin reiniciar (si el fichero no es válido se mantiene la configuración anterior). Simulación: `f <WS> [temp]` (helada), `r <WS>` (lluvia), `ok <WS> [temp]` (clima favorable).
- En cada ciclo hace una única consulta concurrente por ciudad distinta (las WS de la misma ciudad comparten el resultado), con un límite de espera de 3 s por consulta: una ciudad lenta no retrasa a las demás.
- Si OpenWeather no da un dato válido (clave no válida, ciudad inexistente, límite superado `429`, sin red o respuesta no válida) **no se inventan datos ni se cancelan alertas**: no se envía nada para esa WS y Central conserva el último estado real. Cada fallo se registra una vez, al producirse, y su recuperación al volver a responder.
- Límites del plan gratuito de OpenWeather: 60 llamadas por minuto y 1.000.000 al mes. Con una consulta por ciudad distinta cada 4 s se hacen 15 llamadas por minuto por ciudad, así que con más de 4 ciudades distintas a la vez se supera el límite por minuto y OpenWeather responderá `429` en parte de las consultas (se registra y no se inventan resultados). Varias WS pueden compartir ciudad sin coste adicional. Al cargar o cambiar las ciudades, WM_W calcula las consultas por minuto y por día y **avisa si se supera el límite** (configurable con `OPENWEATHER_MAX_CALLS_PER_MIN`); la frecuencia de 4 s no se modifica. Para el ensayo con dos estaciones basta, por ejemplo, `{"WS-01": "Madrid", "WS-02": "Seville"}` (30 consultas/min). Con 2 ciudades en uso continuo se superaría el límite mensual en unos 23 días: no deje WM_W en marcha indefinidamente.
- Al quitar o sustituir una ciudad (fichero o comando `c`), WM_W retira en Central el aviso de error de OpenWeather de la ciudad que ya no consulta (`WEATHER_ERROR_CLEARED`); al arrancar hace lo mismo con los avisos que Central conserve de una ejecución anterior. Nunca se retiran errores de ciudades configuradas ni alertas vigentes: una alerta solo se cancela con un dato válido de clima favorable.
- Mensajes de error: para fallos de conexión (sin red, sin respuesta, error 5xx) se usa el texto de la guía «Imposible acceder al clima. Conexión con OpenWeather no disponible»; para errores identificables se muestra el detalle, p. ej. «Imposible acceder al clima de 'X': sin dato válido de OpenWeather (ciudad no encontrada en OpenWeather, HTTP 404)», clave no válida (401) o límite superado (429).
- **Caída de WM_W:** Central registra la última notificación autenticada de WM_W. Si pasan más de 15 s sin recibir nada (`WM_W_STALE_SECONDS`; WM_W envía cada 4 s), avisa una sola vez (`WEATHER_FEED_LOST`): «WM_W no disponible: sin información meteorológica desde las HH:MM:SS». API_Central lo expone en `weather_feed` y el Front lo muestra como aviso (no como alerta climática). No cambia el estado de las WS, no bloquea riegos, conserva el último clima válido y las alertas vigentes. El aviso se retira al recibir de nuevo datos (`WEATHER_FEED_RESTORED`).
- La clave de `WM_W/api_key.txt` debe tener permisos `600` (`chmod 600 WM_W/api_key.txt`); el contenedor de `docker_run.sh weather` la sigue leyendo.
- `OPENWEATHER_URL` permite apuntar a un servidor simulado en las pruebas (por defecto, el endpoint oficial `https://api.openweathermap.org/data/2.5/weather`).
- Dispone de menú para cambiar ciudades en caliente (`c WS-01 Londres`) o simular heladas/lluvia instantáneas (`f WS-01 -4`, `r WS-01`, `ok WS-01`).

**Paso 2.2 — Operarios de Campo (WM_FO):**
```bash
python WM_FO/WM_FO.py <IP_KAFKA>:9092 FO-01
```

---

### 3. PC de Laboratorio 2 (Estaciones de Riego)

**Paso 3.1 — Monitor de la Estación (WM_WS_M):**
```bash
python WM_WS/WM_WS_M.py 6001 <IP_CENTRAL>:5000 WS-01 --loc "River Park" --registry https://<IP_REGISTRY>:5500 --central-ca <ruta>/central_cert.pem
```
- Se registra automáticamente en `WM_Registry` vía HTTPS para recibir su credencial.
- Se conecta a `WM_Central` por TLS validando su certificado (`--central-ca` o `$WM_CENTRAL_CA`; por defecto `WM_Central/certs/central_cert.pem`). `<IP_CENTRAL>` debe figurar en el SAN del certificado de Central.
- Se autentica en `WM_Central` y recibe su clave de cifrado simétrico única.
- Abre el socket del Engine en el puerto `6001` **solo en la interfaz local (127.0.0.1)**: por él viaja la clave simétrica, así que el Engine debe ejecutarse en la misma máquina que su Monitor y conectarse a `localhost:6001` (con Docker, ambos contenedores con `--network=host`, como en `docker_run.sh`).

**Credenciales (tokens caducables) y motivos de denegación:**
- WM_Registry emite cada credencial con una caducidad (`--token-ttl` o `$WM_REGISTRY_TOKEN_TTL`, por defecto 3600 s). El Monitor la guarda en `WM_WS/.credentials/<WS>.cred` (o `$WM_WS_CRED_DIR`, permisos 0600). Con Docker, `docker_run.sh monitor` la guarda en el volumen `data/credentials`, de modo que reiniciar el contenedor no pierde la autenticación (sin ella, el Registry rechazaría la nueva alta de una WS ya registrada).
- Central responde a una autenticación denegada con un motivo explícito, que se muestra en el Monitor, en la consola de Central, en la auditoría (`AUTH_FAILED`, detalle `Motivo: ...`) y en el Front:
  - `STATUS#REVOKED`: credencial invalidada por una revocación de claves. **Prevalece sobre cualquier otro motivo** (aunque además haya caducado). Solo se recupera con la opción `k` del Monitor.
  - `STATUS#KO#TOKEN_EXPIRED`: el token ha caducado. El Monitor lo renueva automáticamente una vez en WM_Registry presentando su credencial actual y se vuelve a autenticar (nunca tras una revocación).
  - `STATUS#KO#INVALID_CREDENTIAL`: credencial inválida o estación no registrada/dada de baja. No hay renovación automática: use la opción `r` del Monitor.
  - `STATUS#KO#REGISTRY_UNAVAILABLE`: WM_Registry no responde y Central no puede verificar la credencial; el Monitor reintenta y se autentica solo cuando el Registry vuelve.

**Clave simétrica desincronizada (BAD_KEY):**
- Si la clave de una WS deja de coincidir con la de Central (simulable con la opción `x` del Monitor, que la altera y, pulsada de nuevo, la restaura), Central muestra y audita «Imposible conectar con WS X. Mensajes no comprensibles» (`INTEGRITY_FAIL`), el Monitor «Mensajes con WM_Central no comprensibles» y avisa al Engine (`HEALTH#BAD_KEY`), que muestra el mismo error y no admite nuevos riegos (el riego en curso termina con normalidad).
- El estado del canal cifrado se mantiene separado del estado operativo de la WS: la estación conserva su estado (p. ej. DISPONIBLE), pero mientras dura el fallo Central **deniega en el acto** sus riegos («WS X no disponible. Imposible conectar con WS X. Mensajes no comprensibles»), API_Central expone `channel_error` (desde cuándo y cuántas tramas se han rechazado) y el Front lo muestra en la fila de la estación y en «Errores» hasta que se restablece.
- Auditoría: el primer `INTEGRITY_FAIL` de cada episodio se registra siempre; mientras persiste, como máximo uno cada 30 s con el número de tramas omitidas. La recuperación (`CHANNEL_RESTORED`) se registra siempre, con el total de tramas rechazadas durante el episodio.
- La clave nunca se cambia ni se renueva automáticamente por este motivo. Cuando vuelve a coincidir, Central registra `CHANNEL_RESTORED` y el Monitor y el Engine muestran «Comunicación cifrada con WM_Central restablecida». Una re-autenticación (clave nueva) también cierra el episodio; una revocación lo cierra sin recuperación.

**Paso 3.2 — Motor de la Estación (WM_WS_E):**
```bash
python WM_WS/WM_WS_E.py <IP_KAFKA>:9092 localhost:6001
```
- Recibe del Monitor el identificador `WS-01` y la clave simétrica.
- Ejecuta las órdenes de riego y publica telemetría.
- El volumen consumido se calcula con el tiempo real de riego (reloj monotónico): no depende de cuántos ciclos de telemetría se completen, de modo que es correcto aunque un envío a Kafka bloquee temporalmente el bucle (p. ej. broker caído). Incluye el último tramo hasta el cierre y nunca cuenta tiempo posterior a la finalización o interrupción del riego.

**Revocación de claves y recuperación de la estación:**
- Desde Central (CLI `k <WS>`, botón "Restaurar Claves" del Front o `POST /api/action` con `revoke_keys`) se borran las claves de la WS, que queda FUERA DE SERVICIO. Justo antes de borrarla, Central envía por Kafka una última orden `BLOCK` cifrada con esa clave, que detiene el Engine aunque su Monitor no pueda recibir el aviso (p. ej. corte de red con Central). El Monitor lo recibe como respuesta a su siguiente mensaje, ordena al Engine borrar su clave (`CLEAR_KEY`) y bloquearse, y deja de re-autenticarse automáticamente. Tras autenticarse, el Monitor envía al Engine el estado (bloqueado o activo) que indica Central.
- La credencial que la WS usaba al revocarse queda invalidada en Central: solo la recupera la opción `k` del Monitor, que renueva la credencial en WM_Registry y obtiene claves nuevas. Una reconexión automática, un reinicio del Monitor o la opción `a` con la credencial anterior se rechazan (`STATUS#REVOKED`), también si la revocación se hizo con el Monitor desconectado.
- La revocación se guarda en SQLite (tabla `station_security`, solo huellas SHA-256 de credenciales, junto con el bloqueo manual de CENTRAL si lo hay) y sobrevive a reinicios de Central. Tras re-autenticarse, la WS sigue FUERA DE SERVICIO si tiene un bloqueo manual de CENTRAL o una alerta climática vigente; si no, vuelve a servicio.
- Un bloqueo manual de CENTRAL (`b <WS>`) solo se levanta con una activación explícita: la cancelación de una alerta climática restaura únicamente las estaciones bloqueadas por el clima. Como en la Release 1, el bloqueo manual de una estación no revocada no se conserva tras reiniciar Central.
- Un riego en curso se interrumpe (el Monitor bloquea el Engine) y Central lo consolida de inmediato en el historial con el volumen conocido y el motivo `KEYS_REVOKED`, avisando al operario; el `FINISHED` tardío del Engine solo actualiza el volumen de esa transacción. Si el riego estaba pendiente de confirmar, el operario recibe una denegación.
- API_Central expone `keys_revoked` por estación y el Front muestra con él el estado real del token.

**Canal Kafka cifrado Central ↔ Engine (`ws_commands` / `ws_events`):**
- Cada mensaje viaja como `{"ws": "<WS>", "enc": "ENC:<token Fernet>"}`: solo el identificador de la estación es visible (para elegir la clave) y se rechaza cualquier otro campo en claro (`CAMPOS_EXTRA`). Dentro del cifrado van la orden o el evento, el tipo (`cmd`/`evt`), la WS y un número de secuencia creciente.
- Se rechazan los mensajes en claro, manipulados, cifrados con otra clave (anterior o revocada), de otra WS, del sentido contrario o repetidos. Central registra los rechazos en la auditoría (`KAFKA_REJECTED`, como máximo uno cada 30 s por estación y motivo).
- **Alarma aislada tras reiniciar Central (comportamiento conocido):** Central guarda las claves simétricas solo en memoria. Si se reinicia mientras un Engine sigue publicando (p. ej. telemetría de un riego en curso), al volver lee esos eventos atrasados, cifrados con la clave anterior a la nueva autenticación, y no puede descifrarlos: puede aparecer una vez el aviso «Imposible conectar con WS X. Mensajes no comprensibles en Kafka». No indica un fallo actual: el `FINISHED` pendiente se reenvía con la clave nueva y se registra con normalidad. Un fallo real de clave se distingue porque persiste y aparece también en el canal por socket (`INTEGRITY_FAIL`, aviso permanente en el Front).
- Sin clave vigente Central no envía órdenes a esa estación y el Engine no acepta órdenes ni nuevos riegos (tampoco manuales), no publica nada en claro y conserva los `FINISHED` pendientes, que reenvía cifrados al recibir una clave nueva. Al revocarse las claves o darse de baja, el Monitor ordena al Engine borrar la suya (`CLEAR_KEY`); si estaba regando, el Engine cierra la válvula en ese momento (motivo `KEYS_CLEARED`), de modo que la baja del Monitor interrumpe el riego como en la Release 1.
- Central confirma cada `FINISHED` registrado con la orden cifrada `ACK_FINISHED` (también los duplicados). El Engine conserva los `FINISHED` no confirmados y, si su clave cambia antes de la confirmación (re-autenticación, reinicio de Central o revocación), los reenvía cifrados con la clave nueva; Central descarta los duplicados por `transaction_id` y un `FINISHED` de una transacción anterior nunca altera el estado de un riego en curso.
- El Engine guarda en `WM_WS/.engine_state/<WS>.json` (o `$WM_ENGINE_STATE_DIR`; con Docker, `data/engine_state`) la huella de su clave y el último número de secuencia aceptado, para no aceptar órdenes repetidas tras reiniciarse con la misma clave. No contiene la clave.
- Es obligatoria la librería `cryptography` (`pip install -r requirements.txt`) en todas las máquinas: no existe cifrado alternativo y Central, Monitor y Engine no arrancan sin ella.

---

## Despliegue automatizado en los PCs del laboratorio (`deploy/lab.sh`)

Con la parte Cloud ya desplegada en AWS, cada PC del laboratorio se prepara y arranca con uno o dos comandos. Todo se ejecuta con Docker (reutiliza `docker_run.sh` y la imagen `wm_app`), sin IDE ni SSH.

```bash
git clone https://github.com/shh14-ua/Practica-1-SD.git && cd Practica-1-SD    # o, si ya existe: git pull

# PC 1 (WM_W + operarios FO-01 y FO-02)
./deploy/lab.sh setup pc1      # 1ª vez: pide el WM_WEATHER_TOKEN (el de AWS) y la API key de OpenWeather
./deploy/lab.sh pc1 up

# PC 2 (estaciones WS-01 y WS-02: Monitor + Engine)
./deploy/lab.sh setup pc2      # 1ª vez: descarga y verifica los certificados públicos de AWS
./deploy/lab.sh pc2 up
```

- **Configuración** (`deploy/lab.conf`, sin secretos): IPs y puertos de AWS, huellas SHA-256 autorizadas de los certificados, estaciones (ID, ubicación, puerto local) y operarios. Para cambios locales cree `deploy/lab.local.conf` (no versionado) con solo las variables a sustituir; así un `git pull` nunca pisa la configuración local (el script avisa si `lab.conf` tiene cambios sin versionar).
- **Certificados**: `setup pc2` obtiene `central_cert.pem` y `registry_cert.pem` del propio servicio TLS (Central :5000, Registry :5500) y **solo los guarda si su huella SHA-256 coincide con la autorizada** en `lab.conf` y su SAN incluye la IP de AWS (fijación de certificado). No se desactiva ninguna validación TLS. Si ya existe un certificado distinto no se sustituye (con `--replace-certs` se sustituye guardando copia `.bak`, y solo si el nuevo está autorizado). Si la IP de AWS cambia y se regeneran los certificados, hay que actualizar las huellas en `lab.conf`.
- **Secretos** (solo PC 1): se piden sin mostrarlos (`read -s`) y se guardan en `.env` y `WM_W/api_key.txt` con permisos 600 (no versionados). Si ya existen no se vuelven a pedir; un `.env` existente sin el token no se modifica sin confirmación. También se pueden pasar por entorno (`WM_WEATHER_TOKEN`, `OPENWEATHER_API_KEY`).
- **Comprobación previa** (`./deploy/lab.sh check pc1|pc2`, automática en `up`): certificados autorizados, TLS de Central validado, Registry por HTTPS validado, `GET /api/status` de API_Central y metadatos reales de Kafka (el broker debe anunciar `KAFKA_BOOTSTRAP`). Si algo falla no se arranca nada.
- **Sin duplicados**: cada componente tiene un contenedor con nombre fijo (`wm_wm_w`, `wm_fo01`, `wm_ws01_m`, `wm_ws01_e`...). `up`/`start` no hace nada si ya está en marcha, lo reanuda (`docker start`) si está detenido y solo lo crea si no existe. En el PC 2 el Engine se arranca cuando su Monitor ya está autenticado.
- **Persistencia**: `data/certs`, `data/credentials` (credenciales de las WS) y `data/engine_state` sobreviven a `stop`, `down` y reinicios; `down` elimina los contenedores pero nunca `data/`.

| Orden | Efecto |
|---|---|
| `./deploy/lab.sh pc2 status` | Estado de los componentes del PC |
| `./deploy/lab.sh pc2 start ws01-m` | Arranca un componente concreto (útil para lanzarlos uno a uno delante del profesor) |
| `./deploy/lab.sh pc2 stop ws01-e` / `start ws01-e` | Caída y recuperación de un componente (pruebas de resiliencia) |
| `./deploy/lab.sh pc2 restart` | Reinicia todos los componentes del PC |
| `./deploy/lab.sh attach ws01-m` | Menú del componente (`x`, `k`, `s`...). **Salir sin detenerlo: Ctrl-P Ctrl-Q** |
| `./deploy/lab.sh pc1 terminals` | Abre un terminal con el menú de cada componente (si hay `gnome-terminal`) |
| `./deploy/lab.sh pc2 down` | Detiene y elimina los contenedores (conserva `data/`) |

Componentes: PC 1 → `wm-w`, `fo01`, `fo02`; PC 2 → `ws01-m`, `ws01-e`, `ws02-m`, `ws02-e`. Si el usuario del laboratorio no pertenece al grupo `docker`, ejecute los comandos con `sudo`. Cada componente sigue pudiéndose lanzar a mano con `./docker_run.sh` como antes.

## Verificación y Pruebas Automatizadas

Pruebas de API_Central, WM_W y el Front (HTTP, Registry HTTPS y Node.js reales; Kafka simulado):

```bash
python test_api_central.py
python test_front_proxy.py
python test_audit.py
python test_weather.py      # OpenWeather simulado; con OPENWEATHER_API_KEY definida añade una consulta real
```

Las pruebas del canal TLS entre Central y los Monitores están en `test_tls_central.py` (sockets, TLS y Registry HTTPS reales):

```bash
python test_tls_central.py
python test_credential_recovery.py   # tokens caducados, REVOKED/INVALID/REGISTRY_UNAVAILABLE, reinicio del Monitor y BAD_KEY
python test_phase3_fixes.py          # canal cifrado en fallo, auditoría limitada, consumo por tiempo real y API_Central independiente
python test_weather_fixes.py         # errores de ciudades retiradas, límite de consultas, caída de WM_W y mensajes
```

El proyecto incluye una suite de pruebas completa en `test_release2.py`:

```bash
python test_release2.py
```

La suite comprueba automáticamente los 7 aspectos críticos de la Release 2:
1. **TEST 1:** Cifrado y descifrado simétrico con verificación de integridad.
2. **TEST 2:** Alta segura en `WM_Registry` por HTTPS y emisión de credencial.
3. **TEST 3:** Autenticación en `WM_Central` con credenciales de Registry y entrega de clave simétrica única. Rechazo ante credencial no registrada.
4. **TEST 4:** Transmisión de tramas cifradas simétricamente por sockets sin exposición en claro.
5. **TEST 5:** Revocación de claves por parte de Central ante supuesta vulnerabilidad, puesta en "FUERA DE SERVICIO" y rechazo de tramas con clave revocada.
6. **TEST 6:** Alerta meteorológica de congelación (< 0 ºC) de `WM_W` vía `API_Central`, parada y posterior restauración al volver el clima favorable.
7. **TEST 7:** Comprobación del registro estructurado de auditoría en la base de datos (`audit_log`).
