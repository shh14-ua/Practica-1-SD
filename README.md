# WaterManagement Network — Release 2

**Práctica no guiada: Seguridad y API Rest — Sistemas Distribuidos · Curso 2026/2027**
**Autoras:** Sofía Herrmann Herrero y Katia Hanis

Sistema distribuido de gestión, supervisión y seguridad del riego en parques y zonas verdes urbanas (SOA). Esta segunda fase (Release 2) amplía el sistema base incorporando:
1. **API REST propia (API_Central)** expuesta desde el backend y consumida por el módulo Web Front y la oficina meteorológica.
2. **Nuevo módulo meteorológico (WM_W - Weather Control Office)** que consulta la API externa de OpenWeather cada 4 segundos y, en caso de lluvia o heladas (< 0 ºC), deja la estación fuera de servicio sin admitir nuevos riegos (un riego en curso termina con normalidad).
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
  Servidor HTTPS sobre puerto `5500` con certificados SSL. Ofrece endpoints REST (`/api/stations`, `/api/verify`) para que las estaciones se den de alta y obtengan de forma segura su credencial de acceso (`CRED-...`). Sin este paso, Central deniega la autenticación. Además, `POST /api/recover` permite recuperar desde un PC nuevo la identidad de una estación ya registrada con la frase de recuperación del equipo (ver *Frase de recuperación del equipo*).

- **Weather Control Office (WM_W):**
  Supervisa cada 4 segundos el clima de las ciudades de las estaciones conectándose a OpenWeather (`https://api.openweathermap.org/`). Si la temperatura baja de 0 ºC o hay lluvia, notifica la alerta a Central vía `API_Central` (`PUT /api/weather/{ws}`; la cancelación, con `DELETE /api/weather/{ws}/alert`). Si la estación está regando, el riego en curso **termina con normalidad** (no se interrumpe) y después la estación pasa a "FUERA DE SERVICIO"; si no está regando, pasa en el acto. Mientras dura la alerta, Central deniega los nuevos riegos. Cuando el clima vuelve a ser favorable, WM_W notifica la cancelación, se retira la alerta y la estación recupera el servicio automáticamente, siempre que no exista otro motivo de bloqueo (claves revocadas, bloqueo manual de CENTRAL o Monitor desconectado). Incluye menú interactivo y fichero `ciudades.json` para cambiar ubicaciones en tiempo real sin reiniciar el sistema (conforme a los requisitos de evaluación). WM_W, Central y el Front muestran las temperaturas con **dos decimales**, así que la misma medición se ve igual en todos ellos. Solo es presentación: WM_W decide la alerta (< 0 ºC) con el valor original de OpenWeather y Central lo guarda sin redondear.

- **Front (Node.js Web Dashboard):**
  Servidor Node.js ligero que consume `API_Central` y muestra el cuadro de mandos interactivo:
  - Estados de las WS con los colores oficiales de la especificación (Verde = Disponible, Verde parpadeante = Regando, Rojo = Fuga, Naranja = Fuera de Servicio, Gris = Desconectada).
  - Eventos y auditoría clasificados por el significado de la frase completa: incidencias (errores, fugas, desconexiones, denegaciones) en rojo, avisos en ámbar, recuperaciones y vuelta a DISPONIBLE en verde e informativos en neutro.
  - Estado de las claves de seguridad simétricas y botón para **"Restaurar / Revocar Claves"**.
  - Alertas climáticas de `WM_W` y temperatura actual por ciudad.
  - Registro de auditoría en vivo: la pestaña «Auditoría» muestra los últimos 100 eventos (`GET /api/audit`, consultado solo mientras la pestaña está abierta) con fecha, hora, IP de origen, entidad, acción y descripción.
  - Los historiales se actualizan cada 1,5 s sin recargar la página y sin mover lo que se está leyendo: si se sube a eventos anteriores se conserva la posición; si se está al final (o arriba en las listas más recientes primero), los nuevos aparecen solos.
  - Histórico de transacciones de riego en SQLite.

- **WM_WS_M (Monitor):**
  Se conecta a `WM_Registry` vía HTTPS para obtener sus credenciales, se autentica en `WM_Central` por un canal TLS (valida el certificado de Central y su nombre de host) y recibe su clave simétrica única. Cifra simétricamente todas sus comunicaciones con Central. Si Central revoca sus claves (`k <WS>` en la consola de Central o botón "Restaurar / Revocar Claves" del Front), la estación queda FUERA DE SERVICIO y el Monitor no vuelve a autenticarse automáticamente. La recuperación se hace con la opción `k` de su menú: renueva la credencial en WM_Registry, se autentica de nuevo y obtiene una clave simétrica nueva; la estación recupera el servicio si no existe otro bloqueo o incidencia (bloqueo manual de CENTRAL o alerta climática). La opción `a` no sirve para recuperarse de una revocación: con la credencial anterior Central la rechaza (`STATUS#REVOKED`).

- **WM_WS_E (Engine):**
  Simula electroválvula y caudalímetro, recibe la clave simétrica del monitor, ejecuta riegos y publica telemetría. Si recibe el aviso de alerta meteorológica de Central (orden `STOP` con motivo `WEATHER_ALERT`) mientras riega, no interrumpe el riego: este finaliza con normalidad y posteriormente la estación pasa a modo "fuera de servicio".

- **WM_FO (Field Operator):**
  Mantiene la funcionalidad de la entrega anterior para solicitar riegos de forma interactiva o por lotes (`operaciones.txt`).

---

## Estructura del Repositorio

```text
Practica-1-SD/
├── WM_Central/
│   ├── WM_Central.py           # Núcleo Central, servidor de sockets TLS y API_Central REST
│   ├── dashboard.html          # Panel web integrado de respaldo
│   └── certs/                  # Certificado TLS de Central (se genera al arrancar; no se versiona)
├── WM_Registry/
│   ├── WM_Registry.py          # API REST HTTPS de registro y credenciales
│   └── certs/                  # Certificado X.509 y clave RSA-2048 (se generan al arrancar; no se versionan)
├── WM_W/
│   ├── WM_W.py                 # Weather Control Office (OpenWeather + simulación)
│   ├── ciudades.json           # Ubicaciones de las WS editables en caliente
│   └── ciudades_lab.json       # Ciudades del escenario anterior (2 WS); lab.sh genera ciudades_despliegue.json (no versionado)
├── WM_WS/
│   ├── WM_WS_M.py              # Monitor (HTTPS con Registry, TLS y canal cifrado con Central)
│   └── WM_WS_E.py              # Engine (actuador, sensor, telemetría Kafka cifrada)
├── WM_FO/
│   ├── WM_FO.py                # Operarios de campo
│   └── operaciones.txt         # Ejemplo de operaciones por lotes
├── front/
│   ├── package.json
│   ├── server.js               # Servidor web Node.js (proxy de solo consulta/acciones hacia API_Central)
│   └── public/
│       └── index.html          # Dashboard web en tiempo real
├── deploy/
│   ├── lab.sh                  # Despliegue automatizado de los PCs del laboratorio (Docker)
│   ├── lab.conf                # Configuración pública del laboratorio (IPs de AWS, huellas, cantidades, puertos)
│   ├── estaciones.conf         # Ubicación y ciudad de WS-01..WS-20
│   ├── lab_check.py            # Comprobaciones previas y descarga verificada de certificados
│   ├── lab_creds.py            # Ayudante de lab.sh: recuperación por frase y copia cifrada de credenciales
│   └── demo_escenarios.py      # Demostración automática desde el PC 1 (ver «Demostración automática»)
├── prompts/                    # Prompts de IA utilizados
├── common.py                   # Protocolos de sockets, Kafka y utilidades
├── wm_crypto.py                # Criptografía (clave simétrica, Fernet, mensajes Kafka, certificados)
├── docker-compose.yml          # Parte Cloud completa (Kafka, Registry, Central/API_Central, Front)
├── docker-compose.aws.yml      # Ajustes para AWS: Kafka en la instancia Broker-Kafka
├── docker_run.sh               # Lanzamiento de cada componente en Docker (modo manual)
├── run_demo.sh                 # Demostración local en una sola máquina
├── Dockerfile                  # Imagen wm_app (todos los módulos Python)
├── requirements.txt
├── .env.example                # Plantilla de secretos del despliegue (.env no se versiona)
├── test_*.py                   # Pruebas automatizadas (ver «Verificación y Pruebas»)
├── Memoria_*.pdf / .docx       # Memorias de la práctica
├── Nombres.txt                 # Autoras
└── README.md
```

---

## Distribución de los componentes

| Máquina | Componentes | Puertos de entrada |
|---|---|---|
| **AWS · WM-Central** (`56.228.35.30`) | WM_Registry, WM_Central + API_Central, SQLite (`data/central.db`, `data/registry.db`, `data/audit.log`) y Front | `5500` Registry HTTPS · `5000` Central TLS · `8080` API_Central · `3000` Front |
| **AWS · Broker-Kafka** (`16.171.14.87`, privada `172.31.32.90`) | Kafka 3.8.0 (KRaft, un nodo) | `9092` listener EXTERNAL (PCs) · `19092` listener INTERNAL (Central, dentro de la VPC) |
| **PC 1 del laboratorio** | WM_W (OpenWeather real) y operarios WM_FO (`FO-01`..`FO-NN`) | ninguno |
| **PC 2 del laboratorio** | Estaciones de riego: un Monitor WM_WS_M y un Engine WM_WS_E por estación (`WS-01`..`WS-NN`) | ninguno (Monitor ↔ Engine solo por `127.0.0.1`) |

La cantidad de operarios y de estaciones no es fija: se elige al arrancar con `deploy/lab.sh` (`./deploy/lab.sh pc1 up --fo N --ws N` y `./deploy/lab.sh pc2 up --ws N`, de 1 a 20 de cada tipo; sin opciones, la última cantidad usada en ese PC y, la primera vez, 2 FO y 2 WS). En nuestras pruebas hemos trabajado habitualmente con 6 estaciones (`WS-01`..`WS-06`), pero es solo un ejemplo: los comandos de este documento usan también 2, 5 u 8 estaciones.

Flujos: WM_W → API_Central (HTTP 8080, `X-Weather-Token`) · WM_FO y WM_WS_E ↔ Kafka (9092, mensajes de las WS cifrados) · WM_WS_M → Registry (HTTPS 5500) y → Central (TLS 5000) · navegador → Front (3000) → API_Central · Central ↔ Kafka (INTERNAL 19092).

Todo se ejecuta con Docker, sin IDE. En AWS, con `docker compose`; en los PCs, con `deploy/lab.sh` (que usa `docker_run.sh` y la imagen `wm_app`).

---

## Despliegue de la parte Cloud en AWS

La parte Cloud debe estar desplegada y en marcha **antes** de la corrección. Se usan dos instancias EC2:

**Instancia Broker-Kafka.** Kafka ya desplegado (contenedor `kafka`, `restart: unless-stopped`, datos en `/home/ubuntu/kafka-data`). Configuración de *listeners*:

| Listener | Dirección anunciada | Uso |
|---|---|---|
| `EXTERNAL://:9092` | `16.171.14.87:9092` | WM_FO y WM_WS_E desde los PCs (`KAFKA_BOOTSTRAP` en `deploy/lab.conf`) |
| `INTERNAL://:19092` | `172.31.32.90:19092` | WM_Central desde la instancia WM-Central (IP privada de la VPC) |
| `CONTROLLER://:9093` | — | Controlador KRaft interno |

Comando equivalente para recrearlo (solo si hubiera que volver a crear el broker):
```bash
sudo docker run -d --name kafka --restart unless-stopped -p 9092:9092 -p 19092:19092 \
  -v /home/ubuntu/kafka-data:/tmp/kafka-logs \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=EXTERNAL://:9092,INTERNAL://:19092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=EXTERNAL://16.171.14.87:9092,INTERNAL://172.31.32.90:19092 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=EXTERNAL:PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_HEAP_OPTS="-Xms256m -Xmx256m" \
  apache/kafka:3.8.0
```

**Instancia WM-Central.** Registry, Central/API_Central y Front con `docker-compose.yml` + `docker-compose.aws.yml` (este desactiva el Kafka local y conecta Central al listener INTERNAL del broker):
```bash
ssh -i <clave.pem> ubuntu@56.228.35.30
git clone https://github.com/shh14-ua/Practica-1-SD.git WaterManagement-R2   # o: cd WaterManagement-R2 && git pull
cd WaterManagement-R2

# Secretos (solo la primera vez; .env no se versiona)
cp .env.example .env && chmod 600 .env
python3 -c "import secrets; print(secrets.token_urlsafe(24))"   # un valor para WM_ADMIN_TOKEN y otro para WM_WEATHER_TOKEN
#   en .env: WM_ADMIN_TOKEN=..., WM_WEATHER_TOKEN=..., WM_CENTRAL_SAN=56.228.35.30, WM_REGISTRY_SAN=56.228.35.30
#   (opcional) KAFKA_AWS_BOOTSTRAP=<IP_privada_broker>:19092 si el broker cambia de IP

sudo docker compose -f docker-compose.yml -f docker-compose.aws.yml up -d --build
sudo docker compose -f docker-compose.yml -f docker-compose.aws.yml ps
```

Operación en AWS (con `C="sudo docker compose -f docker-compose.yml -f docker-compose.aws.yml"`):

| Orden | Efecto |
|---|---|
| `$C ps` / `$C logs -f central` | Estado de los servicios / log de Central |
| `$C stop front` · `$C start front` | Caída y recuperación de un servicio (Front, API, Registry...) sin tocar el resto |
| `$C restart central` | Reinicio de Central (los Monitores se reconectan solos) |
| `sudo docker attach wm_central_r2` | Consola de Central (`k <WS>` revocar claves, `api off`/`api on`, `b`/`a`...). **Salir sin detenerla: Ctrl-P Ctrl-Q** |
| `$C up -d --build` | Aplicar una nueva versión del código tras `git pull` (conserva `data/`) |

- Central se llama `wm_central_r2` en AWS para no coincidir con el contenedor `wm_central` de la práctica 1 de la misma instancia.
- `data/` (bases de datos SQLite, `audit.log` y certificados con sus claves privadas) persiste entre reinicios y actualizaciones; nunca se versiona.
- Panel web: `http://56.228.35.30:3000/` · API: `http://56.228.35.30:8080/api/status`.
- Security Groups: WM-Central debe admitir `3000`, `5000`, `5500` y `8080`; Broker-Kafka, `9092` (y `19092` solo desde la VPC).
- **Certificados:** los generan Registry y Central en `data/certs/` con la IP pública en su SAN. Los PCs los descargan y solo los aceptan si su huella SHA-256 coincide con la de `deploy/lab.conf` (`CENTRAL_CERT_SHA256`, `REGISTRY_CERT_SHA256`). Si se regeneran (p. ej. cambia la IP), hay que actualizar esas huellas: `openssl x509 -in data/certs/central_cert.pem -outform der | sha256sum`.
- **Restricciones de red:** algunas redes, como eduroam u otras redes con restricciones, pueden bloquear las conexiones salientes hacia puertos no estándar como `3000`, `5000`, `5500` o `9092`. En ese caso las pruebas pueden fallar aunque AWS funcione correctamente. El acceso debe comprobarse desde la red concreta que se esté utilizando (`./deploy/lab.sh check pc1|pc2` clasifica el fallo como `[TIMEOUT]`); cambiar de red o usar un punto de acceso móvil ayuda a identificar si el problema se debe a estas restricciones. No hace falta modificar los Security Groups de AWS por este motivo.

---

## Despliegue automatizado en los PCs del laboratorio (`deploy/lab.sh`)

Con la parte Cloud ya en marcha en AWS, cada PC del laboratorio se prepara y arranca con dos comandos. Todo se ejecuta con Docker (reutiliza `docker_run.sh` y la imagen `wm_app`), sin IDE ni SSH. Requisitos: Docker y `git`; si el usuario no pertenece al grupo `docker`, anteponga `sudo` a los comandos.

### Procedimiento de sesión desde cero (PC nuevo, inicio y cierre)

Los PCs del laboratorio se borran al apagarse (repositorio, `.env`, Docker y credenciales). El procedimiento no depende del PC anterior ni de ninguna copia: cada sesión empieza con `git clone` y la **frase de recuperación del equipo** (ver *Frase de recuperación*).

Antes de empezar: los dos PCs necesitan salida a internet hacia AWS por los puertos **9092** (Kafka) y **8080** (API_Central); el PC 2, además, por **5000** (Central TLS) y **5500** (Registry). Algunas redes (por ejemplo, **eduroam**) pueden bloquear esos puertos; compruébelo desde la red que esté utilizando: las comprobaciones lo indican con `[TIMEOUT]` y, si el puerto 443 sí sale, con el aviso *"la RED de este PC los bloquea"* (ver *Problemas frecuentes*).

**Inicio de sesión: PC 1 (WM_W y operarios)**
```bash
git clone https://github.com/shh14-ua/Practica-1-SD.git && cd Practica-1-SD
./deploy/lab.sh setup pc1                 # imagen, WM_WEATHER_TOKEN y API key de OpenWeather (sin mostrarlos);
                                          # comprueba el token contra Central sin efectos (GET /api/weather/auth)
./deploy/lab.sh pc1 up --fo 2 --ws 5      # comprueba red y token, arranca y resume
```

**Inicio de sesión: PC 2 (estaciones)**
```bash
git clone https://github.com/shh14-ua/Practica-1-SD.git && cd Practica-1-SD
./deploy/lab.sh setup pc2                 # imagen, certificados fijados y RECUPERACIÓN de las estaciones registradas:
                                          # pide la frase de recuperación (sin eco) una sola vez
./deploy/lab.sh pc2 up --ws 5             # arranca WS-01..WS-05 y comprueba que Central las ve operativas
```

`setup pc2` pide a WM_Registry (HTTPS, certificado fijado) credenciales nuevas para las estaciones ya registradas que no tengan aquí su credencial vigente. Da igual cuántas horas o días hayan pasado y qué PC se usó antes. Las estaciones no registradas (p. ej. una WS-06 nueva) no se tocan: el Monitor las registra al arrancar, como siempre, y desde ese momento también se pueden recuperar. Si `pc2 up --ws N` encuentra alguna estación registrada sin credencial vigente, ofrece recuperarla en ese momento.

Si una estación está **en marcha en otro PC** (su Monitor está conectado a Central o tiene un token vigente emitido a otro equipo), se pide confirmar la **transferencia**. Al transferirla, Central cierra la sesión del Monitor antiguo y anula su clave simétrica. Ese Monitor recibe `TRANSFERRED`, deja de prestar servicio y **no reintenta** (no hay expulsiones mutuas). Sin terminal, la transferencia solo se hace con `--transferir`.

El despliegue es correcto solo si el resumen final termina con *"Todos los componentes están en marcha y conectados"*. Cada bloque se cuenta por separado; un contenedor `Up` no basta:
```
  Contenedores en marcha:                10/10
  Monitors autenticados en Central:      5/5        (PC 2)
  Engines enlazados con su Monitor:      5/5        (PC 2)
  Estaciones operativas según Central:   5/5 (Monitor conectado y Engine OK)   (PC 2, vía API_Central)
  Notificaciones de WM_W aceptadas:      5/5 WS     (PC 1)
  Consultas de WM_W a OpenWeather:       correctas  (PC 1)
```
Si algún bloque no está completo, el script termina con código distinto de 0 y muestra el motivo. El estado se calcula con el **último** mensaje de cada componente: un aviso antiguo ya superado no cuenta, y un "autenticado" antiguo no oculta una desconexión posterior.

**Cierre de sesión**: no hay que guardar nada. `./deploy/lab.sh pc2 stop` y `./deploy/lab.sh pc1 stop` (o apagar directamente). Las credenciales se siguen renovando (tokens caducables) y al día siguiente se recuperan de nuevo con la frase.

**Cambio de PC a mitad de sesión (otro PC conserva aún una sesión activa)**:
1. En el PC nuevo: `git clone ...`, `cd Practica-1-SD` y `./deploy/lab.sh setup pc2` (frase del equipo).
2. El script indica `ATENCIÓN: identidad posiblemente ACTIVA en otro equipo: WS-01 ...`; conteste `s` (o use `./deploy/lab.sh recover WS-01 --transferir`).
3. Una estación **con un riego en curso no se transfiere** (ni con `--transferir`): aparece como `REGANDO` y se repite `./deploy/lab.sh recover` cuando termine el riego. Así no se interrumpe ningún riego.
4. `./deploy/lab.sh pc2 up --ws N`: el resumen debe mostrar `Estaciones operativas según Central: N/N`.
5. En el PC anterior, `./deploy/lab.sh pc2 status` muestra esas estaciones con `rechazo definitivo (... TRANSFERIDO a otro equipo)`; no reintentan ni interfieren. Puede detenerlo con `./deploy/lab.sh pc2 down`.

**Problemas frecuentes**

| Síntoma | Causa | Qué hacer |
|---|---|---|
| `check`/`up` muestran `FALLO [TIMEOUT]` en Kafka, Central o Registry (y *"Salida a Internet por el puerto estándar 443: correcta"*) | La **red de este PC bloquea el puerto** de salida (pasó con eduroam con 9092, 5000 y 5500). AWS no tiene la culpa | Use otra red: punto de acceso del móvil o red cableada del laboratorio. `nc -vz -w 5 portquiz.net 9092` lo confirma |
| `Salida a Internet por el puerto 443: FALLO` | Este PC no tiene salida a Internet | Revise la conexión de red del PC |
| `FALLO [RECHAZADA]` | El servicio no está escuchando (contenedor detenido en AWS) | Avise a quien gestiona AWS |
| `FALLO [CERTIFICADO]` | El certificado no es el autorizado en `deploy/lab.conf` | No se continúa nunca. Si AWS cambió el certificado: nueva huella en `lab.conf` y `setup pc2 --replace-certs` |
| `Token de WM_W (WM_WEATHER_TOKEN) en Central: RECHAZADO (HTTP 401)` | `WM_WEATHER_TOKEN` del `.env` de este PC distinto del de Central | `./deploy/lab.sh setup pc1 --token` (lo pide dos veces sin mostrarlo) y `./deploy/lab.sh pc1 up`. WM_W no se arranca con un token rechazado |
| `Notificaciones de WM_W aceptadas: 0/5 WS (Central RECHAZA el token ...)` | Lo mismo, con una Central sin `/api/weather/auth` (versión anterior) | Igual que la fila anterior y después `./deploy/lab.sh pc1 restart wm-w` (recrea solo WM_W) |
| `Frase de recuperación incorrecta` | Frase mal escrita | Repita `./deploy/lab.sh recover`. Tras 5 fallos desde la misma IP en 15 min se bloquea temporalmente (`Demasiados intentos`) |
| `La recuperación por frase no está configurada en WM_Registry` | Falta el paso único de administración en AWS (o se deshabilitó) | Ver *Frase de recuperación* |
| `WS-0N: EN USO en otro equipo: no se ha transferido` | La estación está en marcha en otro PC | Si es intencionado, `./deploy/lab.sh recover WS-0N --transferir` (o conteste `s`) |
| `WS-0N: REGANDO en otro equipo: no se transfiere hasta que termine el riego` | La estación está regando en el otro PC | Espere a que termine el riego y repita `./deploy/lab.sh recover WS-0N --transferir` |
| `Consultas de WM_W a OpenWeather: clave de OpenWeather INCORRECTA (HTTP 401)` | API key de OpenWeather mal copiada o aún no activada (tarda unos minutos tras crearla) | Borre `WM_W/api_key.txt`, `./deploy/lab.sh setup pc1` y `./deploy/lab.sh pc1 restart wm-w` |
| `Consultas de WM_W a OpenWeather: sin acceso a OpenWeather (red ... bloqueada o servicio caído)` | Este PC no llega a `api.openweathermap.org` (red) u OpenWeather no responde | `./deploy/lab.sh check pc1`; si el 443 sale, es una caída de OpenWeather: Central conserva el último estado y muestra el aviso |
| `wsNN-m: rechazo definitivo (... TRANSFERIDO a otro equipo)` | Su identidad se transfirió a otro PC | Es lo esperado en el PC antiguo. Para traerla de vuelta: `./deploy/lab.sh recover WS-NN` en este PC (el Monitor la adopta sin reiniciarse) |
| `wsNN-m: rechazo definitivo (... claves revocadas)` | Central revocó las claves de la estación | Opción `k` del menú del Monitor (`./deploy/lab.sh attach wsNN-m`) |
| `Estaciones operativas según Central: 4/5` | Central no ve el Monitor o el Engine de esa WS | El detalle indica `SIN_MONITOR` o `SIN_ENGINE` y su motivo; `./deploy/lab.sh logs wsNN-m` |
| `AVISO: no se pudo guardar el número de instancias` | Versión antigua del script (lo guardaba en `data/`, propiedad de root) | Ya no ocurre: se guarda en `deploy/lab_state.local/`, sin sudo |

### Frase de recuperación del equipo

Cada estación conserva su **identidad estable** (WS-01, su fila en WM_Registry, su historial y su auditoría en Central) aunque cambie de PC. Para recuperar su credencial en un PC nuevo, sin la credencial anterior, se usa una única frase del equipo:

- **Registry solo guarda un verificador**: `scrypt(frase, sal aleatoria de 16 bytes, N=2^14, r=8, p=1)`. La frase no se guarda en GitHub, ni en ficheros del laboratorio, ni en `.env`, ni en logs.
- La frase se escribe sin eco en `setup pc2` / `recover`. Viaja solo a WM_Registry, por HTTPS con el certificado fijado, y no aparece en argumentos ni en el historial de la terminal. Para automatizar sin terminal existe `WM_RECOVERY_PASSPHRASE`, que se entrega al ayudante por la entrada estándar; no la use en el día a día.
- `POST /api/recover` **no crea estaciones** ni reactiva bajas: solo las ya registradas. Emite una credencial nueva, que sigue siendo un token caducable (TTL de 1 h, renovación normal del Monitor). La anterior deja de valer al instante, así que nadie puede seguir usando una credencial vieja.
- **Fuerza bruta**: 5 fallos por IP o 20 en total en 15 minutos bloquean temporalmente la recuperación (HTTP 429). El alta, la renovación y la autenticación no se ven afectadas.
- **Auditoría**: Registry guarda `IDENTITY_RECOVERED`, `IDENTITY_TRANSFERRED`, `RECOVERY_FAILED`, `RECOVERY_THROTTLED`, `RECOVERY_IN_USE`, `REGISTERED`, `RENEWED`... con IP y equipo, sin secretos. Central audita `IDENTITY_TRANSFERRED` y `SESSION_TRANSFERRED`.
- La autenticación ante Central, la clave simétrica única por WS, el cifrado y la revocación (`restaurar claves` + opción `k` del Monitor) **no cambian**. La frase no sirve para autenticarse ante Central: solo para obtener del Registry una credencial nueva.

**Administración (una sola vez, en AWS; o si la frase se compromete).** Elija una frase de al menos 16 caracteres (mejor 5-6 palabras al azar) y guárdela en el gestor de contraseñas del equipo:
```bash
sudo docker exec -it wm_registry python WM_Registry/WM_Registry.py --db /data/registry.db --set-recovery-passphrase
#   (la pide dos veces sin eco; si ya había una, la anterior deja de valer al instante)
sudo docker exec -it wm_registry python WM_Registry/WM_Registry.py --db /data/registry.db --recovery-status
sudo docker exec -it wm_registry python WM_Registry/WM_Registry.py --db /data/registry.db --disable-recovery   # si se compromete
sudo docker exec -it wm_registry python WM_Registry/WM_Registry.py --db /data/registry.db --audit 30            # últimos eventos
```
Estas órdenes solo actúan sobre la base de datos y terminan: no abren ninguna vía de recuperación permanente ni muestran credenciales. Si se pierde la frase, el administrador establece otra con la misma orden y las estaciones siguen funcionando.

**Preparación (una vez por PC):**
```bash
git clone https://github.com/shh14-ua/Practica-1-SD.git && cd Practica-1-SD    # o, si ya existe: git pull

./deploy/lab.sh setup pc1      # PC 1: construye wm_app y pide (sin mostrarlos) WM_WEATHER_TOKEN y la API key de OpenWeather
./deploy/lab.sh setup pc2      # PC 2: construye wm_app, verifica los certificados de AWS y recupera las estaciones
./deploy/lab.sh check pc1      # (o pc2) comprobación previa: certificados, Central TLS, Registry HTTPS, API_Central y Kafka
```

**Arranque (con el número de instancias que se pida en la corrección, de 1 a 20 de cada tipo):**
```bash
./deploy/lab.sh pc1 up --fo 7 --ws 5   # PC 1: WM_W + FO-01..FO-07; WM_W atiende las estaciones WS-01..WS-05
./deploy/lab.sh pc2 up --ws 5          # PC 2: WS-01..WS-05 (Monitor + Engine cada una; cada Engine tras autenticarse su Monitor)

./deploy/lab.sh pc1 up                 # sin opciones: la última cantidad usada en ese PC (la primera vez, 2 FO y 2 WS)
./deploy/lab.sh pc2 up --ws 8          # ampliar: crea WS-06..WS-08 sin detener ni duplicar WS-01..WS-05
./deploy/lab.sh pc1 up --fo 7 --ws 8   # (y en el PC 1, para que WM_W atienda también WS-06..WS-08, sin reiniciarse)
./deploy/lab.sh pc2 up --ws 5 --dry-run   # muestra el plan (IDs, contenedores, puertos, ubicaciones) sin ejecutar nada
```
Al terminar, `up`, `start` y `restart` muestran un resumen por componente: estado, autenticación del Monitor en Central, enlace del Engine con su Monitor, estaciones cuyas notificaciones de WM_W acepta Central y, solo si algo falla, su último aviso. Después vienen los totales por bloque, las estaciones no arrancadas y la lista de errores (por ejemplo, un puerto local ocupado). Si algo falla, el script termina con código distinto de 0. Pedir menos instancias de las que hay en marcha no detiene ninguna: el script avisa de cuáles siguen activas y cómo detenerlas.

Para lanzarlos uno a uno delante del profesor: `./deploy/lab.sh pc2 start ws01-m`, `./deploy/lab.sh pc2 start ws01-e`...

**Menús de los componentes:** `./deploy/lab.sh attach <componente>` (p. ej. `attach fo07`, `attach ws05-m`, `attach wm-w`). El menú aparece automáticamente al conectarse; **para salir sin detener el componente: Ctrl-P Ctrl-Q**. `./deploy/lab.sh pc2 terminals ws01 ws05-m` abre una ventana con una pestaña por componente indicado (si hay `gnome-terminal`); sin indicar componentes solo se abren si hay 8 o menos en marcha.

| Orden | Efecto |
|---|---|
| `./deploy/lab.sh pc1\|pc2 status [c..]` | Estado, autenticación/enlace y último aviso de todos o de los componentes indicados |
| `./deploy/lab.sh logs ws05-m [-n 50] [-f]` | Log de un componente |
| `./deploy/lab.sh pc2 start ws05` | Arranca (o crea) un componente o una estación completa (`ws05` = `ws05-m` y `ws05-e`); si ya está en marcha no hace nada |
| `./deploy/lab.sh pc2 stop ws01-e` | **Caída** de un componente (pruebas de resiliencia); el resto sigue funcionando |
| `./deploy/lab.sh pc2 start ws01-e` | **Recuperación**: reanuda el mismo contenedor con sus datos (credencial, estado del Engine) |
| `./deploy/lab.sh pc1 restart fo07` | Reinicia uno, varios o (sin nombre) todos los componentes del PC. Comprueba la red antes de detener nada |
| `./deploy/lab.sh pc1 restart wm-w` | Reinicia WM_W; si su token no coincide con el del `.env`, lo recrea con el nuevo (los FO no se tocan) |
| `./deploy/lab.sh setup pc1 --token` | Sustituye `WM_WEATHER_TOKEN` en `.env` (pedido dos veces y sin eco; copia del `.env` anterior en `~/.wm_env_backups/`, permisos 600) |
| `./deploy/lab.sh pc1\|pc2 up` | Tras reiniciar el PC (o si algo se detuvo): comprueba y arranca lo que falte |
| `./deploy/lab.sh pc2 down [c..]` | Elimina todos o los contenedores indicados (conserva `data/`) |
| `./deploy/lab.sh pc1 cities [--reset]` | Regenera las ciudades de WM_W; `--reset` descarta los cambios hechos en ejecución |
| `./deploy/lab.sh setup pc2 --replace-certs` | Sustituye los certificados guardados (solo si los nuevos están autorizados; guarda copia `.bak`) |

Componentes: PC 1 → `wm-w`, `fo01`..`fo20`; PC 2 → `ws01-m`, `ws01-e` .. `ws20-m`, `ws20-e`.

- **Identificadores y puertos**: se generan solos y sin duplicados: `FO-01`..`FO-NN` y `WS-01`..`WS-NN`; contenedores `wm_fo07`, `wm_ws05_m`, `wm_ws05_e`. El Monitor de `WS-NN` escucha a su Engine en `127.0.0.1:(6000 + NN)` (`WS_PORT_BASE`); antes de crearlo se comprueba que el puerto está libre. Los Monitores se arrancan por tandas de 5 (`STARTUP_BATCH`) esperando su autenticación, para no saturar Central y el Registry. Central da de alta los operarios `FO-01`..`FO-20` al arrancar (los existentes conservan sus datos) y las estaciones al autenticarse sus Monitores.
- **Ubicaciones y ciudades** (`deploy/estaciones.conf`, sin secretos): una línea por estación `WS-NN | Ubicación | Ciudad`. El PC 2 usa la ubicación al arrancar cada Monitor; el PC 1 genera con la ciudad `WM_W/ciudades_despliegue.json` (WS-01..WS-N, no versionado), que WM_W relee en caliente. La ciudad de una estación también se puede cambiar en ejecución desde el menú de WM_W (`c WS-05 Valencia`); un `up` posterior conserva ese cambio (`pc1 cities --reset` vuelve a `estaciones.conf`). Para otra configuración sin tocar el fichero versionado, cópielo a `deploy/estaciones.local.conf`.
- **Límite de OpenWeather**: el plan gratuito admite 60 consultas/min y WM_W hace una consulta por ciudad **distinta** cada 4 s (15/min por ciudad, compartida por todas las estaciones de esa ciudad). Por eso las 20 estaciones se reparten entre 3 ciudades (Madrid, Sevilla y Valencia): como máximo 45 consultas/min, con margen. 4 ciudades distintas quedarían justo en el límite (60/min, sin margen) y más de 4 lo superan; el script y WM_W lo avisan.
- **Configuración** (`deploy/lab.conf`, sin secretos): IPs y puertos de AWS, huellas SHA-256 autorizadas de los certificados, cantidades por defecto y máximas, `WS_PORT_BASE` y fichero de estaciones. Para cambios locales cree `deploy/lab.local.conf` (no versionado) con solo las variables a sustituir; así un `git pull` nunca pisa la configuración local (el script avisa si `lab.conf` o `estaciones.conf` tienen cambios sin versionar). Un `lab.local.conf` antiguo con listas fijas (`FO_IDS`, `WS_IDS`, `WS_PORTS`, `WS_LOCS`) se sigue respetando; en ese caso no se usan `--fo`/`--ws`.
- **Certificados**: `setup pc2` obtiene `central_cert.pem` y `registry_cert.pem` del propio servicio TLS (Central :5000, Registry :5500) y **solo los guarda si su huella SHA-256 coincide con la autorizada** en `lab.conf` y su SAN incluye la IP de AWS (fijación de certificado). No se desactiva ninguna validación TLS. Si ya existe un certificado distinto no se sustituye sin `--replace-certs`.
- **Secretos** (solo PC 1): se piden sin mostrarlos (`read -s`) y se guardan en `.env` y `WM_W/api_key.txt` con permisos 600 (no versionados). Si ya existen no se vuelven a pedir; un `.env` existente sin el token no se modifica sin confirmación. También se pueden pasar por entorno (`WM_WEATHER_TOKEN`, `OPENWEATHER_API_KEY`). `WM_WEATHER_TOKEN` debe ser el mismo que el `.env` de AWS. `setup pc1` y las comprobaciones de `pc1 up/start/restart` lo validan con `GET /api/weather/auth` de API_Central: es de solo lectura, no cuenta como información meteorológica, no cambia alertas ni estados, tiene límite de intentos y audita los fallos. El token viaja en la cabecera `X-Weather-Token`, se entrega al ayudante por la entrada estándar y no aparece en argumentos. Si Central lo rechaza, WM_W no se arranca. Con una Central anterior sin ese endpoint, se sigue comprobando con las notificaciones reales (resumen: *notificaciones aceptadas*). Para corregirlo: `setup pc1 --token`, que muestra solo la huella SHA-256 abreviada del token nuevo.
- **Comprobación previa** (`check`, automática en `up`, `start` y `restart`): certificados autorizados, TLS de Central validado, Registry por HTTPS validado, `GET /api/status` de API_Central, token de WM_W (PC 1) y metadatos reales de Kafka (el broker debe anunciar `KAFKA_BOOTSTRAP`). Si algo falla no se arranca nada, y en `restart` tampoco se detiene nada. Cada fallo se clasifica: `[TIMEOUT]` (la red bloquea el puerto), `[RECHAZADA]` (servicio detenido), `[DNS]`, `[RED]`, `[TLS]`, `[CERTIFICADO]` (nunca se ignora) o `[HTTP]`.
- **Sin duplicados**: cada componente tiene un contenedor con nombre fijo (`wm_wm_w`, `wm_fo01`, `wm_ws01_m`, `wm_ws01_e`...). `up`/`start` no hace nada si ya está en marcha, lo reanuda (`docker start`) si está detenido y solo lo crea si no existe. La cantidad usada en cada PC se guarda en `deploy/lab_state.local/` (del usuario y no versionado; no hace falta sudo). Si existe la ubicación antigua `data/lab_state/`, se sigue leyendo.
- **Persistencia**: `data/certs`, `data/credentials` (credenciales de las WS) y `data/engine_state` sobreviven a `stop`, `down` y reinicios; `down` elimina los contenedores pero nunca `data/`. Los contenedores del laboratorio no se relanzan solos tras reiniciar el PC: ejecute `./deploy/lab.sh pc1|pc2 up`.
- `docker attach` no repite la salida anterior, así que `lab.sh attach` envía al componente la señal `SIGWINCH` tras conectarse y este vuelve a mostrar su menú (y su prompt); si usa `docker attach` directamente, puede pulsar Intro o ejecutar `docker kill --signal=WINCH <contenedor>` para verlo.

### Comprobaciones para la corrección (demostración ante el profesor)

Con la parte Cloud en AWS y los dos PCs arrancados como se indica arriba:

| Requisito (guía de corrección) | Cómo se demuestra |
|---|---|
| Despliegue Cloud + PC 1 + PC 2 con Docker | `./deploy/lab.sh pc1 status` y `./deploy/lab.sh pc2 status`; Front en `http://<IP_AWS>:3000` |
| Instancias a petición / caída de un módulo | `./deploy/lab.sh pc2 up --ws 8` (añade WS-06..WS-08); `./deploy/lab.sh pc2 stop ws03-e` y `start ws03-e` |
| Alta / baja / autenticación en WM_Registry (API REST por HTTPS) | Menú del Monitor (`./deploy/lab.sh attach ws05-m`): `r` alta segura, `b` baja, `s` estado (credencial enmascarada). También Postman/`curl` contra `https://<IP_AWS>:5500/api/...` |
| WS no registrada → denegación de Central | `b` en el menú del Monitor: baja en WM_Registry, sesión con Central cerrada y Engine sin clave (el Front la muestra no registrada). Cualquier autenticación con una credencial no registrada (p. ej. la anterior a la baja) recibe `STATUS#KO#INVALID_CREDENTIAL` y se audita `AUTH_FAILED` (lo comprueba `test_release2.py`, TEST 3). `r` la vuelve a dar de alta |
| Tokens caducables y renovación | Front (columna token) y `s` del Monitor; el Monitor renueva solo al caducar (`RENEWED` en la auditoría del Registry) |
| Clave simétrica única por WS, cifrado y error con clave distinta | Opción `x` del Monitor (clave errónea en un extremo): error en Engine, Front y Central; la WS aparece en amarillo en el mapa y en la tabla, y como `NO (cifrado)` en el listado `l` de los FO; `x` otra vez y vuelve a verde |
| Revocar (restaurar) claves y re-autenticación | Central `k WS-01` (o botón "Restaurar Claves" del Front) → FUERA DE SERVICIO; en el Monitor, opción `k` → nuevas claves y DISPONIBLE (si no hay otro bloqueo o alerta climática). La opción `a` con la credencial anterior se rechaza (`STATUS#REVOKED`) |
| WM_W: lluvia/helada, riego que termina con normalidad, restauración | Menú de WM_W (`./deploy/lab.sh attach wm-w`): `c WS-01 <ciudad con lluvia o bajo 0 ºC>` (o la simulación `f WS-01` / `r WS-01`) durante un riego: el riego termina con normalidad, la WS queda FUERA DE SERVICIO y los nuevos riegos se deniegan; al volver a una ciudad favorable (o con `ok WS-01`), se retira la alerta y la WS se restaura. También lo muestra la *Demostración automática* |
| Auditoría estructurada | Front (eventos) y `GET /api/audit` de API_Central (fecha, IP, acción, descripción); Registry: `--audit 30` |
| Resiliencia | Detener Front, API_Central, WM_W o WM_Registry: los riegos siguen; al restituirlos se muestran los mensajes de restauración |
| PC limpio sin copias (identidad estable) | En otro PC: `git clone`, `setup pc2` (frase), `pc2 up --ws N`: mismas WS, mismo historial |

La consola de WM_Registry (`docker attach wm_registry`) lista las estaciones con la credencial **enmascarada** (`l`), porque su salida queda en `docker logs`. La credencial completa de una estación solo se muestra con `c <ID>`, que es una consulta explícita de administración.

### Demostración automática

`deploy/demo_escenarios.py` ejecuta, con un solo comando, una demostración de unos minutos con los componentes ya desplegados (no confundir con `run_demo.sh`, que es una demostración local en una sola máquina):
- **Riegos de varios operarios** (`FO-01`, `FO-02` y `FO-03`) en distintas estaciones, con duraciones de 10, 15, 20 y 30 s: primero simultáneos y después escalonados.
- **Helada durante un riego**: la WS termina su riego con normalidad y queda FUERA DE SERVICIO. Otro operario pide un riego en ella y Central lo **rechaza**. Con clima favorable, la WS vuelve a DISPONIBLE.
- **Lluvia en otra estación**: queda FUERA DE SERVICIO, una solicitud se **rechaza** y, al eliminar la alerta, la WS recupera el servicio y vuelve a regar.

Usa solo las interfaces existentes, sin modificar ni reiniciar ningún componente. Escribe en el menú de cada operario real la orden `r <WS> <seg>` y en el de WM_W `f`, `r`, `ok` y `c`. Lo hace igual que `./deploy/lab.sh attach`, desconectándose con Ctrl-P Ctrl-Q, y comprueba en `docker logs` que el componente confirmó cada orden. Central autoriza o deniega con sus reglas habituales. El script solo **consulta** API_Central (`GET /api/stations` y `GET /api/audit`) para mostrar en la terminal los cambios de estado, los riegos terminados y las solicitudes rechazadas. Para seguirlo, abra el Front (`http://<IP_AWS>:3000`).

**Requisitos previos:**
- Parte Cloud en marcha en AWS.
- **PC 1** con WM_W y al menos los operarios `FO-01`..`FO-03`, por ejemplo `./deploy/lab.sh pc1 up --fo 3 --ws 6`.
- **PC 2** con al menos 2 estaciones DISPONIBLES, conectadas y sin alertas, por ejemplo `./deploy/lab.sh pc2 up --ws 6`.
- En el PC 1, `python3` y Docker accesibles para el usuario.

**Ejecución** (en el **PC 1**, desde la raíz del repositorio):
```bash
python3 deploy/demo_escenarios.py --dry-run   # solo comprobaciones y plan: no envía ninguna orden
python3 deploy/demo_escenarios.py             # demostración (pide Intro para empezar)
python3 deploy/demo_escenarios.py --ws WS-01,WS-02,WS-03 --fo FO-01,FO-02,FO-03 --pausa 10
```
Antes de empezar comprueba los contenedores (`wm_wm_w`, `wm_fo01`..), API_Central, los operarios registrados, que Central recibe el clima de WM_W y el estado de las estaciones. No usa para el clima ninguna WS que ya tenga una simulación manual previa en WM_W. Mientras se ejecuta, no escriba en los menús de WM_W ni de los FO.

**Detener y restaurar:**
- **Ctrl-C** (una vez) para la demostración. El script deja de enviar órdenes y quita las simulaciones de clima que él mismo activó (`c <WS> <ciudad>` en WM_W, con la ciudad real del fichero de ciudades de WM_W, `WM_W/ciudades_despliegue.json` por defecto). Los riegos ya autorizados terminan solos con normalidad.
- **Al terminar normalmente** hace la misma restauración: no deja alertas simuladas pendientes. Si el clima **real** de la ciudad es adverso, la alerta se mantiene, y el script indica que no la ha creado él.
- Si el script se cierra a la fuerza (p. ej. `kill -9`), una nueva ejecución se niega a empezar hasta ejecutar `python3 deploy/demo_escenarios.py --restaurar`, que quita las simulaciones pendientes.

### Mecanismo anterior (opcional): copia cifrada de credenciales (`lab.sh creds`)

> Con la *frase de recuperación* configurada **no hace falta**: `pc2 stop` ya no ofrece la copia. Se conserva para entornos sin esa configuración (Registry de una versión anterior) y como alternativa manual.

Cada estación tiene una credencial emitida por WM_Registry, guardada solo en el PC que ejecuta su Monitor (`data/credentials/`). Registry exige esa credencial para renovarla o volver a registrar la estación, así que en un PC nuevo sin ella el Monitor no puede autenticarse. La solución es llevar una **copia cifrada** de un PC a otro (por ejemplo, por Google Drive), sin cambiar la autenticación de Registry y sin bajas administrativas.

**Al terminar una clase** (en el PC de las estaciones):
```bash
./deploy/lab.sh pc2 stop          # 1. detiene los Monitores y ofrece la copia cifrada: acepte (Intro)
./deploy/lab.sh creds backup      #    (equivalente, si no la aceptó: copia cifrada de TODAS las credenciales)
```
Al terminar, el script muestra la ruta del fichero, por ejemplo `~/wm_credenciales/wm_credenciales_20261210-131500.wmcred`.

3. Suba ese fichero a vuestra carpeta privada de Google Drive.
4. Borre de Drive las copias anteriores, para usar siempre la última.

**Al llegar a clase o el día de la corrección** (en el PC de las estaciones, que puede ser otro distinto):

1. Descargue de Google Drive el último `.wmcred` (queda en `~/Descargas`).
2. Prepare el PC y despliegue las estaciones:
   ```bash
   git pull
   ./deploy/lab.sh setup pc2          # solo la primera vez en ese PC
   ./deploy/lab.sh pc2 up --ws 2      # o --ws 7, o las que pida el profesor
   ```
3. Si faltan credenciales, el propio `pc2 up` (o `setup pc2`) lo detecta y propone el `.wmcred` más reciente de `~/Descargas`.
4. Pulse Intro para aceptarlo, o escriba otra ruta.
5. Introduzca la contraseña. Se restauran las credenciales y arrancan las estaciones; no hace falta entrar en AWS.

Ejemplo con 2 WS:
```bash
./deploy/lab.sh pc2 up --ws 2
#   [lab] Faltan las credenciales de WS-01 WS-02 (... ya registradas en WM_Registry ...)
#   [lab] Fichero .wmcred a restaurar [~/Descargas/wm_credenciales_20261210-131500.wmcred] (n = continuar sin restaurar):
#   Contraseña de la copia:
#       WS-01: restaurada
#       WS-02: restaurada
#       WS-07: restaurada (en reserva)       <- no se usa hoy, pero se conserva para la próxima copia
```

Ejemplo con 7 WS, con una copia que solo tiene WS-01, WS-02 y WS-07:
```bash
./deploy/lab.sh pc2 up --ws 7
#   [lab] Sin credencial y libres en WM_Registry (se registrarán al arrancar): WS-03 WS-04 WS-05 WS-06
#   (restaura WS-01, WS-02 y WS-07; WS-03..WS-06 se registran como estaciones nuevas)
```

Comandos útiles:

| Orden | Efecto |
|---|---|
| `./deploy/lab.sh creds status --ws 7` | Qué credenciales son **vigentes** según WM_Registry, cuáles no lo son, cuáles faltan y cuáles se registrarán como nuevas; ofrece restaurar |
| `./deploy/lab.sh creds restore FICHERO [--solo WS-01,WS-07]` | Restauración manual; con `--solo`, el resto de estaciones de la copia queda en reserva |
| `./deploy/lab.sh creds verify FICHERO` | Comprueba la copia y si cada credencial es la vigente, sin mostrar su contenido |
| `./deploy/lab.sh creds backup /media/$USER/USB` | Copia en otra carpeta (por defecto `~/wm_credenciales`; nunca dentro del repositorio) |

**Número de estaciones variable.**
- La copia incluye todas las credenciales existentes, con cualquier ID (WS-01, WS-02 y WS-07, por ejemplo).
- Las estaciones que no se arrancan en una sesión quedan **en reserva** (`data/credentials_reserva/`). Entran en la siguiente copia y se activan solas, sin contraseña, cuando se arrancan.
- Las estaciones que no están en la copia ni registradas en Registry se registran normalmente al arrancar.

**Credenciales más recientes.**
- Registry acepta renovar una credencial caducada si es la vigente, así que una copia de otro día sirve.
- Pero cada renovación (al caducar el token o con `k` tras una revocación) emite una credencial nueva e invalida la anterior.
- Para no confundirlas, `backup` y `restore` preguntan a WM_Registry cuál es la vigente. Son consultas de solo lectura (`/api/verify`) por HTTPS, con el certificado fijado.
- `restore` nunca sustituye una credencial vigente por una anterior. Si la de este PC ya no es la vigente y la de la copia sí, la sustituye y conserva la anterior como `.prev-FECHA`.
- `backup` no guarda credenciales que ya no son vigentes. Indica qué hacer: restaurar antes la copia más reciente.
- Si no se puede determinar cuál es la vigente (Registry no accesible, o ninguna lo es), **se detiene sin modificar nada** y muestra las opciones.
- Antes de arrancar, `pc2 up`/`start` comprueban la vigencia. Una estación con la credencial no vigente, o registrada pero sin credencial en el PC, no se arranca (ni su Engine) mientras no se restaure una copia válida. Si WM_Registry no responde, no se da nada por vigente: se avisa y el resumen dirá si los Monitors se autentican.

**Seguridad.**
- Cifrado autenticado: scrypt con sal aleatoria y Fernet (AES + HMAC-SHA256). Una contraseña errónea o una copia alterada se rechazan.
- La contraseña la elegís vosotras. Se pide sin eco, no se guarda en ningún sitio y nunca va en argumentos, variables de entorno ni logs.
- Las credenciales nunca se muestran.
- Los ficheros restaurados quedan con permisos 0600 y la copia con 0600.
- `*.wmcred` está en `.gitignore`, y el script se niega a guardar la copia dentro del repositorio.

**Uso diario.**
- Haga siempre la copia **al final** de cada clase, con los Monitores detenidos.
- No ejecute la misma estación en dos PCs a la vez.
- Use siempre la última copia de Drive.
- Si se pierde la credencial vigente de una estación (sin copia válida), se recupera con la frase del equipo: `./deploy/lab.sh recover WS-NN`.
- La copia incluye también `data/engine_state/` (último número de secuencia de órdenes de cada Engine). No es imprescindible: está ligado a la clave de sesión, que cambia en cada autenticación.

---

## Despliegue manual y referencia de cada componente

Las secciones anteriores describen el despliegue real (AWS + `deploy/lab.sh`). Esta sección documenta cada componente por separado: sirve para un despliegue local en una sola máquina (`docker compose up -d --build`, con Kafka incluido) y para lanzar instancias adicionales a mano.

### 1. Parte Cloud (Kafka, WM_Registry, WM_Central, API_Central, SQLite y Front)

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
| `GET /api/weather/auth` | WM_W (`X-Weather-Token`) | Solo comprueba el token (200/401/503, 429 tras 10 fallos por minuto). Sin efectos: no cuenta como dato de WM_W ni cambia estados |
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
- Sin `WM_WEATHER_TOKEN` no arranca. El secreto viaja en una cabecera: si API_Central se publica con HTTPS, use su URL `https://`.
- Clave de OpenWeather: variable `OPENWEATHER_API_KEY`, opción `--key`, fichero `WM_W/api_key.txt` (o `--key-file`; no versionado ni copiado a la imagen Docker: `docker_run.sh weather` monta `WM_W/` como volumen) o comando `k` del menú (no se guarda ni aparece en los logs).
- Ciudades: comando `c <WS> <ciudad>` del menú o edición del fichero de ciudades (`--cities`, por defecto `WM_W/ciudades.json`); los cambios del fichero se aplican en el siguiente ciclo sin reiniciar (si el fichero no es válido se mantiene la configuración anterior). Simulación: `f <WS> [temp]` (helada), `r <WS>` (lluvia), `ok <WS> [temp]` (clima favorable).
- En cada ciclo hace una única consulta concurrente por ciudad distinta (las WS de la misma ciudad comparten el resultado), con un límite de espera de 3 s por consulta: una ciudad lenta no retrasa a las demás. Todo el ciclo cabe en los 4 s: nunca se lanza una consulta o notificación encima de otra que siga en curso para la misma ciudad o WS, una respuesta de OpenWeather llegada fuera de su ciclo cuenta como «sin respuesta a tiempo» y las notificaciones a API_Central se informan en el orden real. Un fallo de conexión inmediato se reintenta una vez si queda tiempo en el ciclo; si persiste, se muestra en ese mismo ciclo.
- Mientras OpenWeather no responde, WM_W repite en cada ciclo el aviso a Central (sin duplicar eventos): Central sabe así que WM_W sigue activo y muestra el fallo de OpenWeather, no «WM_W no disponible».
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
- El estado del canal cifrado se mantiene separado del estado operativo de la WS: la estación conserva su estado (p. ej. DISPONIBLE), pero mientras dura el fallo Central **deniega en el acto** sus riegos («WS X no disponible. Imposible conectar con WS X. Mensajes no comprensibles»), API_Central y el snapshot `ws_status` de Kafka exponen `channel_error` (desde cuándo y cuántas tramas se han rechazado) y la disponibilidad efectiva `available_for_watering`. Así, todos los interfaces muestran que la WS **no admite nuevos riegos** sin cambiar su estado operativo:
  - el listado `l` de los FO indica `NO (cifrado)` en la columna «NUEVOS RIEGOS», con DISPONIBLE en amarillo y una línea `[INCIDENCIA]`;
  - el panel de consola de Central añade la misma línea bajo la estación;
  - el Front muestra la estación en amarillo en el mapa (🔐), el estado DISPONIBLE en amarillo con el aviso «No admite nuevos riegos» en la tabla y en el detalle, oculta su botón «Regar» y la cuenta en el contador «Sin riegos 🔐»;
  - todo vuelve a verde en cuanto se restablece la clave (`x` otra vez), sin reiniciar nada. Una revocación (`k`) o una alerta climática prevalecen: la WS pasa a FUERA DE SERVICIO.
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

## Verificación y Pruebas Automatizadas

Pruebas de API_Central, WM_W y el Front (HTTP, Registry HTTPS y Node.js reales; Kafka simulado):

```bash
python test_api_central.py
python test_front_proxy.py
python test_front_events.py # colores del Front: incidencias en rojo, avisos en ámbar, recuperaciones en verde
python test_audit.py
python test_weather.py      # OpenWeather simulado; con OPENWEATHER_API_KEY definida añade una consulta real
```

Las pruebas del canal TLS entre Central y los Monitores están en `test_tls_central.py` (sockets, TLS y Registry HTTPS reales):

```bash
python test_tls_central.py
python test_tls_handshake_dos.py     # conexiones TCP que no completan TLS no bloquean Registry (5500) ni Central (5000)
python test_lab_scaling.py           # despliegue de 1 a 20 FO/WS (plan, IDs, puertos, ciudades); con WM_LAB_DOCKER_TEST=1, 1->7->20 reales en Docker aislado
python test_lab_creds.py             # copia cifrada de credenciales (lab.sh creds) con WM_Registry real: nº variable de WS, vigencia, reserva
python test_lab_deploy.py            # despliegue robusto (lab.sh): red clasificada, token de WM_W, fallos de OpenWeather, recuperación por frase, resumen
python test_identity_recovery.py     # identidad estable: frase del equipo, PC limpio, límite de intentos, transferencia sin bucles, riego en curso
python test_credential_recovery.py   # tokens caducados, REVOKED/INVALID/REGISTRY_UNAVAILABLE, reinicio del Monitor y BAD_KEY
python test_phase3_fixes.py          # canal cifrado en fallo, auditoría limitada, consumo por tiempo real y API_Central independiente
python test_weather_fixes.py         # ciudades retiradas, límite de consultas, caída de WM_W, mensajes y fallos intermitentes
python test_revocation.py            # revocación de claves y recuperación de la estación
python test_kafka_encryption.py      # canal Kafka cifrado Central <-> Engine
python test_watering_flow.py         # flujo completo de riego, re-autenticación y resiliencia
python test_transaction_duplicates.py
python test_block3_fixes.py
python test_menu_redraw.py           # menús interactivos: redibujado al conectarse con docker attach
```

El proyecto incluye una suite de pruebas de integración en `test_release2.py`, que necesita un Kafka real en `localhost:9092` (p. ej. `docker compose up -d kafka`; usa los puertos 5010, 8090 y 5520):

```bash
python test_release2.py
```

La suite comprueba automáticamente los 7 aspectos críticos de la Release 2:
1. **TEST 1:** Cifrado y descifrado simétrico con verificación de integridad.
2. **TEST 2:** Alta segura en `WM_Registry` por HTTPS y emisión de credencial.
3. **TEST 3:** Autenticación en `WM_Central` con credenciales de Registry y entrega de clave simétrica única. Rechazo ante credencial no registrada.
4. **TEST 4:** Transmisión de tramas cifradas simétricamente por sockets sin exposición en claro.
5. **TEST 5:** Revocación de claves por parte de Central ante supuesta vulnerabilidad, puesta en "FUERA DE SERVICIO" y rechazo de tramas con clave revocada.
6. **TEST 6:** Alerta meteorológica de congelación (< 0 ºC) de `WM_W` vía `API_Central` sobre una estación sin riego en curso: paso a "FUERA DE SERVICIO" y posterior restauración a "DISPONIBLE" al cancelarse la alerta.
7. **TEST 7:** Comprobación del registro estructurado de auditoría en la base de datos (`audit_log`).
