# Registro de Consultas y Prompts a la IA
## Práctica WaterManagement — Sistemas Distribuidos (Curso 26/27)

- **Release 1:** prompts utilizados durante la primera entrega.
- **Release 2:** prompts de implementación, corrección y pruebas de la segunda entrega.

---

# RELEASE 1 — Prompts utilizados durante la primera entrega

**Prompt 1.** Tengo que hacer una práctica de Sistemas Distribuidos con sockets y Kafka. Te pego el enunciado, ¿me haces un resumen de lo que hay que entregar?

**Prompt 2.** ¿Qué módulos me piden exactamente? Me lío con Central, Monitor, Engine y FO

**Prompt 3.** Explícame con un esquema sencillo cómo se comunican entre sí los módulos WM_Central, WM_WS y WM_FO

**Prompt 4.** ¿Qué parte va por sockets y qué parte va por Kafka según el enunciado?

**Prompt 5.** No entiendo bien la diferencia entre el Monitor y el Engine de una estación, ¿por qué hacen falta los dos?

**Prompt 6.** ¿Qué estados puede tener una estación de riego y cuándo pasa de uno a otro?

**Prompt 7.** Hazme una tabla con los estados (disponible, regando, fuga, fuera de servicio, desconectada) y qué color tiene cada uno en el panel

**Prompt 8.** ¿Qué pasa si el Monitor está conectado pero el Engine no? ¿Es fuga o desconectada?

**Prompt 9.** Dime en qué orden me conviene implementar los módulos para no atascarme

**Prompt 10.** Somos dos en el equipo, ¿cómo nos repartimos el trabajo para no pisarnos el código?

**Prompt 11.** ¿Qué estructura de carpetas me recomiendas para el repositorio?

**Prompt 12.** Quiero hacerlo en Python, ¿qué librerías voy a necesitar para sockets, Kafka y base de datos?

**Prompt 13.** ¿Qué versión de Python es mejor usar para que funcione igual en el laboratorio y en mi portátil?

**Prompt 14.** ¿Cómo creo un entorno virtual y un requirements.txt para que mi compañera pueda instalar lo mismo?

**Prompt 15.** Explícame qué es un broker de Kafka y qué es un tópico, que nunca lo he usado

**Prompt 16.** ¿Cuántos tópicos necesito para las peticiones de los operarios, las respuestas, las órdenes a las estaciones y la telemetría?

**Prompt 17.** Propón un diseño de los mensajes que se intercambian, en forma de lista, antes de escribir código

**Prompt 18.** ¿Qué debería guardar en la base de datos? ¿Solo el historial de riegos o también las estaciones?

**Prompt 19.** Hazme un plan de trabajo por semanas teniendo en cuenta que la entrega es en noviembre

**Prompt 20.** Resúmeme los criterios de la guía de corrección para ir comprobándolos según avance

**Prompt 21.** El enunciado dice que las tramas llevan STX, datos, ETX y LRC. ¿Qué es el LRC y cómo se calcula?

**Prompt 22.** Escríbeme una función en Python que construya una trama con STX, el mensaje, ETX y el LRC

**Prompt 23.** Ahora la función contraria: que lea una trama, compruebe el LRC y devuelva el mensaje

**Prompt 24.** ¿El LRC se calcula incluyendo el STX o no? Me da dudas con lo que pone el enunciado

**Prompt 25.** Si el LRC no coincide, ¿qué se supone que debo contestar? ¿Un NACK?

**Prompt 26.** Haz una prueba rápida que construya una trama, le cambie un byte y compruebe que se detecta el error

**Prompt 27.** A veces recv me devuelve medio mensaje, ¿cómo lo gestiono?

**Prompt 28.** ¿Y si me llegan dos tramas pegadas en la misma lectura?

**Prompt 29.** Hazme una clase pequeña que acumule bytes y vaya sacando tramas completas

**Prompt 30.** El enunciado habla de un handshake inicial con ENQ y ACK, ¿cómo lo implemento en cliente y en servidor?

**Prompt 31.** ¿Qué hago si el otro lado no contesta nunca? Quiero poner un timeout pero no sé dónde

**Prompt 32.** ¿Cuál es la forma correcta de cerrar un socket para que no queden conexiones colgadas?

**Prompt 33.** Me sale un ResourceWarning de unclosed socket al terminar, ¿cómo lo evito?

**Prompt 34.** ¿Se puede hacer sendall desde dos hilos sobre el mismo socket sin problemas?

**Prompt 35.** Quiero una función genérica que abra una conexión, envíe una trama y espere la respuesta

**Prompt 36.** Necesito leer direcciones tipo host:puerto de los argumentos, ¿cómo lo parseo bien y con valores por defecto?

**Prompt 37.** Explícame cómo funciona KafkaProducer en Python y cómo compruebo que el mensaje se ha enviado de verdad

**Prompt 38.** ¿Qué diferencia hay entre enviar y esperar el future.get y no esperar?

**Prompt 39.** Hazme una función que cree el productor y reintente si Kafka todavía no ha arrancado

**Prompt 40.** Lo mismo para el consumidor, quiero que no confirme los mensajes automáticamente

**Prompt 41.** ¿Qué pasa con el group_id? ¿Todos los módulos pueden compartir el mismo?

**Prompt 42.** Si un mensaje de Kafka no es un JSON válido, mi programa se cae. ¿Cómo lo protejo?

**Prompt 43.** Quiero poner los nombres de los tópicos como constantes en un único archivo para no equivocarme escribiéndolos

**Prompt 44.** Añade unos colores ANSI para los logs, pero que no rompan la terminal si no los soporta

**Prompt 45.** Revisa este common.py y dime si ves algo mal o que se pueda mejorar [código pegado]

**Prompt 46.** Tengo un error: BrokenPipeError al enviar una trama cuando el otro lado cierra, ¿cómo lo trato?

**Prompt 47.** Vamos con WM_Central. ¿Cómo monto un servidor TCP que acepte varios monitores a la vez?

**Prompt 48.** ¿Mejor un hilo por conexión o asyncio? Son pocas estaciones pero quiero que sea sencillo

**Prompt 49.** Explícame cómo debería registrar Central a un Monitor cuando se conecta

**Prompt 50.** ¿Qué verifica Central al recibir el registro de una estación? ¿Que exista en la base de datos?

**Prompt 51.** Al conectarse un Monitor sin Engine la estación debería quedar en fuga, ¿cómo lo organizo?

**Prompt 52.** ¿Cuándo pasa a disponible? Cuando el Monitor avisa de que el Engine ya está bien

**Prompt 53.** Crea las tablas de SQLite para estaciones y para el historial de riegos

**Prompt 54.** ¿Qué campos debería tener el historial para poder comprobar luego todo en la memoria?

**Prompt 55.** ¿Cómo guardo la ubicación de cada estación y la recupero al reiniciar Central?

**Prompt 56.** Una vez reiniciado Central quiero que todas las estaciones salgan como desconectadas hasta que se conecten, ¿cómo lo hago?

**Prompt 57.** Necesito acceder a SQLite desde varios hilos, me da database is locked. ¿Qué hago?

**Prompt 58.** ¿Una conexión por hilo o una global con un lock?

**Prompt 59.** Escribe la lógica para validar una petición de riego, que solo se acepte si la estación está disponible

**Prompt 60.** Si la estación está ocupada, ¿qué mensaje le devuelvo al operario?

**Prompt 61.** Quiero que si el Engine no confirma el inicio en 10 segundos la petición se cancele

**Prompt 62.** Escribe el consumidor de Kafka que recibe la telemetría y actualiza el caudal y el volumen de cada estación

**Prompt 63.** Cuando termina un riego, ¿cómo guardo el resumen en la base de datos?

**Prompt 64.** ¿Cómo evito guardar dos veces el mismo riego si Kafka me repite el mensaje?

**Prompt 65.** Dame una idea para identificar de forma única cada riego, algún tipo de identificador de transacción

**Prompt 66.** Quiero confirmar los mensajes de Kafka solo después de haberlos guardado en la base de datos

**Prompt 67.** ¿Qué pasa si falla la escritura en SQLite? No quiero decirle al operario que todo fue bien

**Prompt 68.** Ya tenía una base de datos de pruebas sin la columna del identificador, ¿cómo la actualizo sin perder datos?

**Prompt 69.** Cuando se cierra el socket de un Monitor, la estación debe pasar a desconectada. ¿Dónde lo detecto?

**Prompt 70.** Si el Monitor se cae durante un riego, ¿qué hago con el volumen acumulado hasta ese momento?

**Prompt 71.** Implementa los comandos de bloquear y activar una estación desde Central

**Prompt 72.** ¿Cómo evito que una estación bloqueada se reactive sola si su Engine falla y se recupera?

**Prompt 73.** Quiero un bloquear todas y activar todas. En activar todas, que no active las que no tienen Engine

**Prompt 74.** Una estación sin Engine que se activa debe volver a fuga, no a disponible, ¿cómo lo controlo?

**Prompt 75.** Haz que el log de Central ponga la hora y el identificador de la estación en cada línea

**Prompt 76.** Si un Monitor se reconecta rápido, el socket antiguo sigue ahí. ¿Cómo lo sustituyo?

**Prompt 77.** Revisa estas consultas SQL y dime si alguna es vulnerable a inyección [código pegado]

**Prompt 78.** Cierra Central de forma limpia con Ctrl+C: hilos, sockets y base de datos

**Prompt 79.** No entiendo por qué mi hilo consumidor de Kafka se queda parado, mira este código [código pegado]

**Prompt 80.** Pasamos al Monitor. Tiene que hablar con Central como cliente y con el Engine como servidor, ¿cómo lo estructuro?

**Prompt 81.** Quiero que el Monitor pregunte al Engine por su estado cada segundo

**Prompt 82.** ¿Qué respuesta debería dar el Engine? ¿OK y KO?

**Prompt 83.** Si el Engine responde KO el Monitor debe avisar a Central de la fuga

**Prompt 84.** Cuando el Engine vuelve a responder OK, avisar de que la avería está resuelta

**Prompt 85.** Si el socket del Engine se cierra, tratarlo como que no hay Engine

**Prompt 86.** Añade un mensaje de latido hacia Central para que sepa que sigue vivo

**Prompt 87.** Si Central se cae, el Monitor debe intentar reconectar solo cada pocos segundos

**Prompt 88.** ¿Cómo evito un bucle de reintentos que me ponga la CPU al 100 por cien?

**Prompt 89.** Quiero que el Monitor le asigne su identificador al Engine al conectarse

**Prompt 90.** Los parámetros del Monitor deben venir por línea de comandos: puerto, dirección de Central, id y ubicación

**Prompt 91.** Si Central reinicia, el Monitor tiene que volver a registrarse automáticamente

**Prompt 92.** Pasa también el estado de bloqueo en el mensaje de salud para que el Engine lo sepa

**Prompt 93.** ¿Se puede capturar Ctrl+C en el Monitor para avisar a Central antes de cerrar?

**Prompt 94.** Ahora el Engine. ¿Cómo simulo un caudal que varíe un poco entre 8 y 12 litros por minuto?

**Prompt 95.** ¿Cómo calculo el volumen acumulado cada segundo a partir del caudal?

**Prompt 96.** Quiero que el riego se pare solo cuando pase el tiempo pedido, sin depender de Kafka

**Prompt 97.** Crea un hilo temporizador que cierre la electroválvula al terminar la duración

**Prompt 98.** El Engine tiene que publicar un evento de inicio, luego telemetría cada segundo y al final un evento de fin

**Prompt 99.** ¿Cómo garantizo ese orden aunque Kafka vaya lento?

**Prompt 100.** Si falla el envío del evento de inicio, no debería mandar telemetría sin sentido

**Prompt 101.** Haz un menú por consola con opciones para regar a mano, parar, simular avería y salir

**Prompt 102.** Con la tecla k quiero alternar avería y funcionamiento normal

**Prompt 103.** Si hay avería durante un riego, se cierra la válvula y se termina con motivo LEAK

**Prompt 104.** Si el Monitor se desconecta en mitad de un riego, cerrar inmediatamente la válvula

**Prompt 105.** Si el estado es bloqueado, que no deje iniciar ningún riego

**Prompt 106.** Me sale un deadlock entre el temporizador y el hilo de inicio, mira este código [código pegado]

**Prompt 107.** ¿Puedes revisar los locks del Engine? Creo que estoy bloqueando demasiado tiempo

**Prompt 108.** Si Kafka está caído cuando termina un riego, ¿cómo guardo el resumen para enviarlo después?

**Prompt 109.** ¿Cómo vacío esa cola de pendientes cuando Kafka vuelva, sin enviar dos veces lo mismo?

**Prompt 110.** Si me llegan dos intentos de vaciado a la vez, ¿cómo evito que se pisen?

**Prompt 111.** El Engine debe consumir las órdenes de Kafka solo de su estación. ¿Cómo las filtro?

**Prompt 112.** Implementa las órdenes de iniciar, parar, bloquear y activar desde Central

**Prompt 113.** Un riego de duración cero lo quiero tratar como manual, hasta que pulse f

**Prompt 114.** Redondea la telemetría para que el JSON no lleve decenas de decimales

**Prompt 115.** Ahora WM_FO, el operario. ¿Cómo hago que envíe una petición de riego por Kafka?

**Prompt 116.** Quiero que solo muestre los mensajes que van dirigidos a su identificador

**Prompt 117.** ¿Cómo espero la autorización de Central sin bloquear toda la aplicación?

**Prompt 118.** Haz que espere el resumen final antes de dejarme pedir otro riego

**Prompt 119.** Necesito un comando para listar las estaciones y su estado

**Prompt 120.** El comando de riego tiene la forma r WS-01 15, ¿cómo lo parseo bien con espacios de más?

**Prompt 121.** Si escribo mal el identificador de estación quiero que me avise antes de enviar nada

**Prompt 122.** Añade el modo por fichero: leer operaciones.txt y lanzar los riegos uno tras otro

**Prompt 123.** Entre un riego y el siguiente tiene que esperar cuatro segundos, ¿cómo lo meto?

**Prompt 124.** Si Central deniega un riego en modo fichero, que lo anote y siga con el siguiente

**Prompt 125.** Si Central tarda más de cinco segundos en responder, que avise al usuario

**Prompt 126.** Si cierro el operario a mitad de un riego, el riego debe seguir, ¿lo puedes comprobar?

**Prompt 127.** Cuando lo vuelvo a abrir con el mismo identificador, que reciba el resumen que se perdió

**Prompt 128.** ¿Cómo uso los offsets de Kafka para eso?

**Prompt 129.** Muestra el resumen final con el volumen, la duración y el motivo de fin

**Prompt 130.** Comprueba al arrancar que el broker de Kafka responde antes de enseñar el menú

**Prompt 131.** Argumentos por línea de comandos: dirección de Kafka, id del operario y opción de fichero

**Prompt 132.** Dos operarios a la vez no deberían verse los mensajes, ¿cómo lo verifico?

**Prompt 133.** Haz un script bash para lanzar tres operarios pidiendo riegos en distintas estaciones

**Prompt 134.** Necesito un panel web en Central, ¿cómo lo sirvo desde el propio programa en Python?

**Prompt 135.** Quiero un endpoint que devuelva el estado de todas las estaciones en JSON

**Prompt 136.** Diseña un HTML sencillo con una tabla de estaciones: id, ubicación, estado, caudal, volumen y operario

**Prompt 137.** Los colores tienen que ser verde, verde parpadeante, rojo, naranja y gris según el estado

**Prompt 138.** Añade unos contadores arriba con cuántas estaciones hay en cada estado

**Prompt 139.** Haz que se refresque cada segundo sin recargar la página entera

**Prompt 140.** Quiero botones para regar y bloquear cada estación, y otros generales

**Prompt 141.** Añade una consola de mensajes en la parte inferior con los eventos de Central

**Prompt 142.** Quiero también una vista de mapa con las estaciones agrupadas por zonas

**Prompt 143.** Crea una pestaña de simulador de operario para pedir riegos desde la web sin abrir terminal

**Prompt 144.** Y otra pestaña con el historial de riegos de la base de datos

**Prompt 145.** El dashboard no debe bloquear los hilos de Kafka y sockets, ¿cómo lo separo?

**Prompt 146.** Quiero poder dar de alta una estación nueva sin reiniciar Central

**Prompt 147.** Ese alta solo debería aceptarse desde la propia máquina, ¿cómo lo restrinjo?

**Prompt 148.** Valida que el identificador de la estación tenga el formato WS- y al menos dos dígitos

**Prompt 149.** Los botones de bloquear parecen no hacer nada, revisa este JavaScript [código pegado]

**Prompt 150.** Mejora los estilos para que se vea bien en pantallas pequeñas

**Prompt 151.** Quiero un tema oscuro con tipografía legible

**Prompt 152.** Necesito un Dockerfile para ejecutar cualquiera de los módulos con Python

**Prompt 153.** ¿Qué imagen base uso para que pese poco?

**Prompt 154.** Copia primero los requisitos para aprovechar la caché de capas

**Prompt 155.** Hazme el docker-compose con Kafka, Zookeeper y Central

**Prompt 156.** Kafka tarda en arrancar y Central falla porque no lo encuentra, ¿cómo ordeno el arranque?

**Prompt 157.** Añade un healthcheck a Kafka para que Central espere a que esté listo

**Prompt 158.** Quiero un script docker_run.sh que reciba el módulo y sus parámetros y lo ejecute en un contenedor

**Prompt 159.** Que el script admita monitor, engine y fo con los argumentos que ya tienen

**Prompt 160.** Necesito que la base de datos se conserve cuando reinicie el contenedor de Central

**Prompt 161.** Estoy en el laboratorio de AWS y no puedo conectar con Kafka desde fuera, ¿qué configuro en los listeners?

**Prompt 162.** ¿Qué puertos tengo que abrir en el grupo de seguridad?

**Prompt 163.** ¿Cómo despliego Central y Kafka en una instancia y las estaciones en los portátiles?

**Prompt 164.** Me da PermissionError al escribir la base de datos en el volumen, ¿qué pasa?

**Prompt 165.** ¿Cómo veo los logs de todos los contenedores a la vez?

**Prompt 166.** El contenedor de Central parece activo pero no responde en el 8080, ¿cómo lo diagnostico?

**Prompt 167.** Si paro un contenedor con docker stop quiero que el Engine cierre la válvula antes

**Prompt 168.** Escribe un run_demo.sh que levante todo para la demostración

**Prompt 169.** ¿Cómo limpio contenedores y volúmenes antiguos antes de empezar de cero?

**Prompt 170.** Comprueba en el script que docker y docker compose están instalados antes de empezar

**Prompt 171.** ¿Funcionará igual en un ordenador con Apple Silicon que en uno con Intel?

**Prompt 172.** Con docker ps no sé cuál es el contenedor de cada estación, ¿cómo los nombro?

**Prompt 173.** Quiero comprobar desde un contenedor que puedo llegar al puerto 5000 de Central

**Prompt 174.** Quiero tests automáticos sin necesidad de arrancar Kafka real, ¿cómo lo simulo?

**Prompt 175.** Haz un broker falso en memoria con tópicos y consumidores

**Prompt 176.** Y unos sockets falsos para conectar Central y Monitor dentro del test

**Prompt 177.** Escribe un test del flujo completo: operario pide riego, Central autoriza, Engine riega y el resumen llega a SQLite

**Prompt 178.** Prueba que si el reloj de Central va adelantado dos minutos la duración sigue saliendo bien

**Prompt 179.** Test: el Monitor se desconecta durante un riego y la válvula se cierra por MONITOR_DOWN

**Prompt 180.** Test: avería en el Engine, la estación pasa a fuga y vuelve a disponible al recuperarse

**Prompt 181.** Test: Central se detiene en mitad de un riego, el riego termina y no se aceptan nuevos

**Prompt 182.** Test: Kafka va lento, ¿la válvula se cierra a la hora justa?

**Prompt 183.** Test de que el evento de fin nunca se envía antes que el de inicio

**Prompt 184.** Test de activar todas con estaciones en distintos estados

**Prompt 185.** Test de que un bloqueo se mantiene aunque el Engine se desconecte y vuelva

**Prompt 186.** Test del alta dinámica de una estación nueva sin alterar las demás

**Prompt 187.** Test del endpoint de alta: que rechace peticiones externas e identificadores como WS-7

**Prompt 188.** Test de que un timeout de Kafka no hace que el Monitor detecte una falsa desconexión

**Prompt 189.** Test de riego de 2 segundos con Kafka bloqueado 4 segundos: ¿se cierra a los 2?

**Prompt 190.** Test de Kafka caído durante un riego: el resumen debe guardarse cuando vuelva

**Prompt 191.** Test de que el mismo evento de fin duplicado solo se cuenta una vez

**Prompt 192.** Test con la base de datos bloqueada: Central no debe confirmar el mensaje

**Prompt 193.** Test de migración desde una base de datos antigua sin perder filas

**Prompt 194.** Este test falla de forma intermitente, ¿puede ser una condición de carrera? [salida pegada]

**Prompt 195.** Me sale AssertionError en test_watering_flow, mira la salida [salida pegada]

**Prompt 196.** ¿Cuánto debería tardar la batería completa? A mí me tarda más de un minuto

**Prompt 197.** Explica en pocas líneas qué prueba cada test para ponerlo en la memoria

**Prompt 198.** Vuelve a ejecutar mentalmente la guía de corrección y dime qué puntos podrían fallar

**Prompt 199.** Hemos detectado que a veces los riegos duran un segundo de más, ¿dónde puede estar el fallo?

**Prompt 200.** Corrige el control de duración del Engine y añade una prueba que lo cubra

**Prompt 201.** Al caerse Kafka el Monitor dejaba de contestar, ¿qué lo bloquea?

**Prompt 202.** Después de la caída de Kafka quedan estaciones en regando cuando ya no riegan, ¿cómo lo evito?

**Prompt 203.** Revisa todo el código buscando sockets sin cerrar y excepciones sin capturar

**Prompt 204.** Ayúdame a estructurar la memoria: introducción, arquitectura, componentes, protocolos, decisiones, despliegue y pruebas

**Prompt 205.** Redacta la introducción y los objetivos de la práctica a partir de este enunciado

**Prompt 206.** Explica la arquitectura general para la memoria con un tono formal pero claro

**Prompt 207.** Describe cada módulo en un apartado propio, con sus responsabilidades

**Prompt 208.** Explica el protocolo de tramas con STX, ETX y LRC como si fuera para alguien que no conoce la práctica

**Prompt 209.** Describe los tópicos de Kafka y para qué sirve cada uno

**Prompt 210.** Explica el esquema de la base de datos y por qué guardamos esos campos

**Prompt 211.** Justifica nuestras decisiones de diseño, sobre todo la separación entre Monitor y Engine

**Prompt 212.** Escribe el apartado de resiliencia: qué pasa cuando cae cada componente

**Prompt 213.** Redacta la guía de despliegue paso a paso con los comandos que usamos

**Prompt 214.** Convierte mis notas de cada prueba en un apartado con objetivo, procedimiento, resultado y conclusión

**Prompt 215.** Revisa la redacción de la prueba 3 para que quede más clara

**Prompt 216.** Estas pruebas están numeradas distinto que en la guía, ¿cómo lo ordeno?

**Prompt 217.** Sugiere un pie de figura para cada captura que te paso

**Prompt 218.** Hazme una lista de los defectos que encontramos y cómo los corregimos

**Prompt 219.** Escribe unas conclusiones breves de lo aprendido

**Prompt 220.** ¿Qué archivos tengo que entregar y cuáles no?

**Prompt 221.** Revisa la memoria completa y dime qué falta o qué está repetido

**Prompt 222.** Corrige faltas de ortografía y de estilo sin cambiar el contenido

**Prompt 223.** Haz un README con los pasos para ejecutar la práctica desde cero

**Prompt 224.** Prepárame unas notas para explicar el sistema en la defensa

---

# RELEASE 2 — Prompts de implementación, corrección y pruebas

**Prompt 1.** Lee la Figura 1 del enunciado, el esquema conceptual del sistema, y hazme una tabla con una fila por cada componente que aparezca en el diagrama. Para cada componente quiero saber cuatro cosas: su nombre, si en la leyenda figura como componente a desarrollar por el estudiante o como componente market as-is, si pertenece a la Release 1 o es nuevo en la Release 2, y en qué máquina o entorno hay que desplegarlo según la Guía mínima de despliegue. Antes de la tabla, explícame brevemente qué significa cada categoría de la leyenda.

**Prompt 2.** Saca del enunciado todos los requisitos funcionales de WM_Registry y clasifícalos en alta, baja y autenticación de WS. Para cada uno dime qué método HTTP usa, qué datos entran y salen, y qué evidencia de corrección pide la guía.

**Prompt 3.** Enumera los tres pilares de seguridad que se exigen: canal cifrado Registry-WS, cifrado simétrico Central-WS y auditoría. Para cada uno indica qué componentes intervienen, qué requisito concreto de la guía de corrección lo evalúa y qué evidencia tengo que preparar, ya sea captura, log o test.

**Prompt 4.** Hazme un diagrama de secuencia textual del flujo completo: la WS se registra en Registry, obtiene credenciales con token caducable, se autentica en Central, recibe clave simétrica única, envía mensajes cifrados, Central responde y se registra auditoría. Indica en cada paso qué mensaje se envía y qué se audita.

**Prompt 5.** Identifica todas las diferencias entre la Release 1 y la Release 2 según el documento y prepara una checklist de regresión para no perder funcionalidad base, porque la guía exige que se mantenga toda la funcionalidad de la Release 1.

**Prompt 6.** Prepara una checklist de todos los entregables exigidos: memoria con portada, informe descriptivo de componentes, código fuente, guía de despliegue paso a paso y capturas de funcionamiento integrado; repositorio GitHub UA_SD con la estructura común de WM_Central, WM_WS, WM_FO, nuevos módulos, prompts, Readme.md y Nombres.txt; y acceso concedido al profesor. Indica qué apartado de la guía de corrección evalúa cada entregable.

**Prompt 7.** Desglosa la Guía mínima de despliegue en una tabla con componente, máquina o cloud, tecnología y evidencia requerida. Incluye que la parte Cloud, es decir WM_Central, API_Central, SQLite, Kafka, Front y WM_Registry, debe llegar ya desplegada y funcionando en Railway o AWS el día de la corrección, y que los módulos de laboratorio deben desplegarse con Docker sin IDE.

**Prompt 8.** Explícame con tus palabras qué significa canal cifrado entre WM_Registry y WM_WS_M y qué opciones técnicas existen, como HTTPS, TLS o RSA. Dime cuál elegirías, por qué, y cómo evitarías que los datos de identificación de la WS viajen en claro.

**Prompt 9.** Redacta un plan de trabajo semanal hasta la fecha de entrega, semana del 13 de diciembre de 2026, con hitos verificables. Incluye un hito de despliegue completo funcionando en Cloud y en los dos PCs de laboratorio al menos una semana antes de la corrección.

**Prompt 10.** Enumera todos los eventos que deben registrarse en el log de auditoría según el punto 4 de CENTRAL y la guía de corrección: fecha y hora, quién y desde dónde, es decir IP de la WS e IP del FO, qué acción, como autenticaciones fallidas o exitosas, fugas, cambios de estado de la WS, bloqueos y errores, y parámetros o descripción. Propón el formato JSON exacto de cada tipo de evento.

**Prompt 11.** Interpreta el requisito clave simétrica única por WS. Explícame por qué es importante que sea única, cómo se verifica en la corrección, es decir que un cambio en una clave en solo un extremo provoque incidencia solo en esa WS, y cómo se refleja el error en WM_WS_E, Front y WM_Central.

**Prompt 12.** Resume el mecanismo de restaurar claves de la Central y su efecto sobre la WS afectada. Incluye cómo se recupera el servicio cuando WM_WS_M hace una nueva autenticación desde su menú y qué eventos de auditoría se generan en cada paso.

**Prompt 13.** Explica el ciclo de vida de una WS ante una alerta climática: alerta, parada, si está regando finaliza con normalidad, fuera de servicio, cancelación y restauración. Indica qué mensaje se muestra en cada interfaz, WM_WS_E, Front y WM_Central, en cada fase.

**Prompt 14.** Identifica qué datos del JSON de OpenWeather se necesitan para decidir si se riega o no, como la temperatura en main.temp en Kelvin y las condiciones de lluvia en weather y rain. Explica cómo convertir Kelvin a Celsius y qué umbral usar.

**Prompt 15.** Diseña una tabla de estados posible para una WS, como registrada, autenticada, activa, fuera de servicio y bloqueada, con las transiciones válidas. Indica qué mensaje se muestra en WM_WS_E, Front y WM_Central en cada estado y qué evento de auditoría corresponde a cada transición.

**Prompt 16.** Analiza el requisito de que WM_W consulte cada 4 segundos y qué implicaciones tiene para el rate limit de OpenWeather Free, que son 60 llamadas por minuto. Propón una estrategia para múltiples ciudades sin exceder el límite, usando caché, agrupación o cola, y explica cómo lo documentarías.

**Prompt 17.** Propón una estructura de carpetas y módulos para el repositorio GitHub que refleje la arquitectura de la Figura 1 y cumpla la estructura común exigida: WM_Central, WM_WS, WM_FO, nuevos módulos, prompts, Readme.md y Nombres.txt. Incluye un README con instrucciones de despliegue y un Nombres.txt con los datos del grupo.

**Prompt 18.** Elabora una matriz de riesgos técnicos, como Kafka en cloud, TLS autofirmado, SQLite en Railway, Docker en laboratorio, caída abrupta de módulos y rate limit de OpenWeather. Añade mitigaciones concretas y explica cómo cada riesgo se refleja en la evaluación de resiliencia.

**Prompt 19.** Redacta los criterios de aceptación, o Definition of Done, para cada módulo nuevo: WM_W, WM_Registry, API_Central y Front, y también para las modificaciones de WM_Central y WM_WS. Alinéalos con los apartados de la guía de corrección: despliegue, funcionamiento base, seguridad, resiliencia y general.

**Prompt 20.** Crea un glosario de términos del enunciado y de la guía: WS, WM_WS_M, WM_WS_E, WM_FO, WM_W, WM_Central, API_Central, MITM, ACL, SASL, token caducable, restauración de claves, market as-is, resiliencia y degradación elegante.

**Prompt 21.** Diseña el contrato REST de WM_Registry: endpoints, métodos HTTP, códigos de estado y cuerpos JSON para alta, baja y autenticación de WS. Debe poder consumirse desde Postman y desde cualquier aplicación externa que se autentique correctamente, tal como pide la guía.

**Prompt 22.** Propón un modelo de datos para WM_Registry con ID de WS, localización, credenciales con hash y salt, estado y expiración del token. Incluye el esquema SQLite con índices y restricciones de unicidad.

**Prompt 23.** Diseña el contrato de API_Central: endpoints para consultar estado de FO, WS, riegos en curso, clima, alertas de WM_W, mensajes de error y mensajes de WM_W, y para recibir alertas y cancelaciones de WM_W. Indica qué endpoint consume el Front y cuál consume WM_W.

**Prompt 24.** Define el formato JSON de una alerta climática enviada por WM_W a API_Central, con ciudad, WS afectadas, tipo de alerta, frío o lluvia, temperatura y timestamp. Define también el formato de su cancelación, incluyendo cómo se identifica la alerta para poder cancelarla.

**Prompt 25.** Diseña el formato del mensaje de autenticación WS a Central: campos, cifrado del token, nonce, timestamp y respuesta esperada con clave simétrica. Explica cómo se valida el token caducable y se evita replay.

**Prompt 26.** Diseña el formato del mensaje cifrado WS_E a Central para telemetría o riego. Indica qué se cifra, cómo se serializa, cómo se incluye el nonce o contador anti-replay y cómo se detecta una clave incorrecta.

**Prompt 27.** Explica cómo modelarías la clave simétrica única por WS en la base de datos de la Central: tabla, campos, relación con la WS y almacenamiento seguro. Todo debe quedar nunca en código, y debes explicar cómo se verifica que no aparece en el repositorio.

**Prompt 28.** Propón la estructura del log de auditoría en formato JSON Lines o CSV, con fecha, hora, origen, es decir IP de WS o FO, acción y parámetros o descripción. Explica cómo consultarlo desde API_Central o el Front e incluye un ejemplo de cada tipo de evento exigido.

**Prompt 29.** Diseña el endpoint de restaurar claves de la Central: método, parámetros, efecto, borrar claves de una WS específica y dejarla fuera de servicio, respuesta y evento de auditoría asociado. Explica cómo se refleja en el Front.

**Prompt 30.** Define los códigos de error HTTP que usará API_Central para casos de WS no registrada, no autenticada, bloqueada, fuera de servicio y clave incorrecta. Indica qué mensaje textual debe mostrarse en cada interfaz, por ejemplo: Imposible conectar con WS X. Mensajes no comprensibles. o WS X no disponible. WS fuera de servicio.

**Prompt 31.** Propón un esquema de versionado de la API, del tipo /api/v1/..., y justifica su utilidad para la corrección, para la resiliencia ante cambios y para que el profesor pueda probarla con Postman.

**Prompt 32.** Diseña el flujo de baja de una WS en WM_Registry. Explica qué ocurre con sus credenciales, su clave simétrica y su estado en Central y en el Front, y qué evento de auditoría se genera.

**Prompt 33.** Elabora un diagrama de clases o de componentes, en texto o Mermaid, para WM_Central tras las modificaciones de la Release 2. Incluye su relación con API_Central, Registry, Kafka y WS, y explica cómo se refleja la modularidad evaluada.

**Prompt 34.** Define cómo se identificará la localización de una WS, con ciudad y lat/lon, y cómo se mapea a la consulta de OpenWeather por nombre de ciudad. Explica qué ocurre si la ciudad no existe en OpenWeather.

**Prompt 35.** Propón un mecanismo para que WM_W sepa qué WS están en cada ciudad y notifique solo a las afectadas. Explica cómo se actualiza si una WS cambia de ciudad o se da de baja, sin reiniciar el sistema.

**Prompt 36.** Diseña la interfaz del menú de WM_WS_M con la nueva opción de registro en WM_Registry, la de autenticación en Central y la de reautenticación tras restauración de claves. Debe mostrar el estado actual y los errores controlados.

**Prompt 37.** Diseña la interfaz del menú de WM_W para introducir o modificar ciudades y el API_KEY de OpenWeather sin reiniciar ninguna parte del sistema, tal como exige la guía de corrección. Explica cómo se refleja el cambio en las notificaciones.

**Prompt 38.** Define el formato de configuración, ya sea archivo .env, YAML o JSON, para URLs de Registry, Central, API_Central, API key de OpenWeather y puertos. Debe evitar parámetros fijos en el código, y explicarás cómo se documenta en la memoria.

**Prompt 39.** Propón cómo el Front consumirá API_Central: endpoints, frecuencia de polling y estructura de la vista de dashboard. Asegúrate de que se pueda invocar simultáneamente desde varios navegadores y que toda la información se obtenga de API_Central.

**Prompt 40.** Diseña los widgets del dashboard: estado WS con registro, activación, token enmascarado y localización; operarios; riegos en curso; mensajes de error; mensajes de WM_W; clima y alertas. Indica qué endpoint alimenta cada widget.

**Prompt 41.** Explica cómo representarías en el Front el estado fuera de servicio por alerta climática frente a bloqueada por restauración de claves, y cómo se muestra el error de comunicación por clave incorrecta en todos los interfaces oportunos.

**Prompt 42.** Define un esquema de autenticación para el Front, si decides protegerlo, que es opcional. Justifica si es necesario según el enunciado y la guía, teniendo en cuenta que el Front es público y debe poder abrirse desde cualquier navegador.

**Prompt 43.** Propón cómo estructurarías los topics de Kafka, si usas Kafka, para Central y WS y para eventos de auditoría. Explica cómo aplicarías cifrado SSL/TLS, autenticación SSL/SASL y autorización ACL, que son puntos extra en la guía.

**Prompt 44.** Diseña la estrategia de reconexión de WM_WS_M si la Central cae o si pierde la clave simétrica. Indica qué mensajes debe mostrar, como Imposible conectar con WM_Central o Mensajes con WM_Central no comprensibles, e incluye cómo se recupera al restituirse el servicio.

**Prompt 45.** Elabora un diagrama de secuencia para el caso de restaurar claves, la WS queda fuera de servicio, WM_WS_M se reautentica desde su menú, obtiene nuevas claves y recupera servicio. Incluye los eventos de auditoría generados y los mensajes mostrados en cada módulo.

**Prompt 46.** Compara AES-GCM, AES-CBC y ChaCha20-Poly1305 para el cifrado simétrico de mensajes entre Central y WS. Recomienda uno y justifica la elección para incluirla en la memoria, explicando cómo cumple el requisito de algoritmo elegido justificado en la memoria.

**Prompt 47.** Explica cómo derivar una clave simétrica única por WS a partir de un secreto maestro o de las credenciales del Registry, y cómo garantizar que las claves no residen en el código, que es un requisito explícito de la guía.

**Prompt 48.** Propón un esquema de generación de credenciales en WM_Registry con token aleatorio, hash, salt y expiración. Explica cómo almacenarlas de forma segura, porque la guía exige tokens caducables y que las claves no residan en el código.

**Prompt 49.** Diseña el canal seguro WM_WS_M a WM_Registry con opciones como TLS autofirmado, HTTPS con certificado propio o RSA híbrido. Añade ventajas e inconvenientes y explica cómo evitarías exponer en claro los datos de identificación de la WS, tal como exige la guía.

**Prompt 50.** Explica paso a paso cómo configurar un certificado autofirmado para WM_Registry y cómo confiar en él desde el cliente WS en el PC de laboratorio. Indica cómo documentarlo en la memoria como evidencia de seguridad.

**Prompt 51.** Diseña el protocolo de autenticación WS a Central: qué se envía, cómo se evita replay attack con nonce, timestamp o contador, y cómo se valida el token caducable. Incluye qué ocurre si el token ha expirado.

**Prompt 52.** Propón cómo verificar la integridad de los mensajes cifrados con MAC, HMAC o AEAD, y por qué es necesario frente a MITM. Explica cómo se detecta un mensaje manipulado en Central.

**Prompt 53.** Explica qué es un ataque MITM y cómo el cifrado simétrico con clave única por WS lo mitiga en este sistema. Indica cómo lo demostrarías en la corrección con Wireshark o mitmproxy y qué evidencia capturarías.

**Prompt 54.** Diseña el mecanismo de restaurar claves: cómo invalidar la clave de una WS sin afectar a las demás, cómo se refleja la incidencia en WM_WS_E, Front y WM_Central, y cómo se recupera cuando la WS se reautentica.

**Prompt 55.** Propón cómo auditar los intentos de autenticación fallidos y qué información mínima debe registrarse sin filtrar secretos. Incluye IP de origen, timestamp y motivo del fallo.

**Prompt 56.** Diseña una política de rotación de claves, que es opcional, y explica su relación con el botón de restaurar claves y con los tokens caducables. Indica cómo se documentaría como aspecto técnico reseñable.

**Prompt 57.** Explica cómo evitar que las credenciales de WS viajen en claro en logs, en el Front o en la memoria, y cómo verificar que no aparecen en el repositorio GitHub.

**Prompt 58.** Propón cómo el Front puede mostrar el estado token de una WS sin exponer el token real, por ejemplo enmascarado, con hash o como estado booleano, cumpliendo el requisito de visualización de token de la guía.

**Prompt 59.** Diseña el formato de un evento de auditoría para autenticación exitosa y otro para autenticación fallida, con todos los campos exigidos por la guía: fecha, hora, quién, desde dónde, qué acción y parámetros.

**Prompt 60.** Explica cómo registrar la IP de origen de una WS y de un operario FO en el log de auditoría, y cómo obtenerla en cada caso, con socket o cabeceras HTTP.

**Prompt 61.** Propón una estrategia para que el log de auditoría sea inmutable o al menos resistente a manipulación, usando append-only o hash chain, y cómo documentarlo en la memoria.

**Prompt 62.** Diseña el evento de auditoría para cambio de situación de la WS, por ejemplo de activa a fuera de servicio y luego restaurada. Indica qué parámetros incluiría y cómo se muestra en el Front.

**Prompt 63.** Diseña el evento de auditoría para incidencia o fuga. Indica qué parámetros incluiría y cómo se simularía en la corrección para demostrar que se audita.

**Prompt 64.** Explica cómo auditar las alertas y cancelaciones de WM_W en la Central, y cómo se muestran en el Front junto con el clima actual.

**Prompt 65.** Propón cómo separar logs operacionales de logs de seguridad y por qué es recomendable para la corrección y para la claridad de la memoria.

**Prompt 66.** Explica cómo cifrar la comunicación con Kafka usando SSL/TLS y qué pasos de configuración implicaría en Railway o AWS, como punto extra de la guía.

**Prompt 67.** Compara autenticación SSL frente a SASL en Kafka y recomienda una para este caso. Justifica la elección y explica cómo se documentaría como aspecto técnico reseñable.

**Prompt 68.** Explica qué es ACL en Kafka y cómo limitar qué WS puede producir o consumir en qué topic, como mecanismo de autorización. Indica cómo se refleja en la seguridad evaluada.

**Prompt 69.** Propón cómo gestionar los secretos, como API key de OpenWeather, claves simétricas y credenciales de Registry, en Railway o AWS Labs, usando variables de entorno o secrets manager. Explica cómo evitar que residan en el código, tal como exige la guía.

**Prompt 70.** Diseña un mecanismo para que WM_WS_M reciba la clave simétrica de forma segura tras autenticarse y la almacene localmente de forma protegida, con archivo de permisos restringidos o variables de entorno. Explica cómo se verifica que no está en el código.

**Prompt 71.** Explica cómo evitar que la clave simétrica se imprima en consola o en logs de depuración, y cómo verificar que no aparece en el repositorio ni en las capturas de la memoria.

**Prompt 72.** Propón cómo verificar que un mensaje recibido en Central proviene realmente de la WS legítima y no de un atacante con la clave robada, usando nonce, contador y timestamp. Explica cómo se audita un intento de suplantación.

**Prompt 73.** Diseña el flujo de WS no registrada intenta autenticarse, con la respuesta y el evento de auditoría que debe generar. Debe cumplir el requisito de la guía: Una WS no registrada no puede autenticarse y recibe la denegación correspondiente.

**Prompt 74.** Diseña el flujo de WS bloqueada por restauración de claves intenta enviar mensajes y cómo la Central los rechaza mostrando el error en WM_WS_E, Front y WM_Central, tal como exige la guía.

**Prompt 75.** Explica cómo el Registry puede emitir credenciales de un solo uso o con expiración, es decir tokens caducables, y cómo afectaría al flujo de autenticación y reautenticación tras restauración de claves.

**Prompt 76.** Propón cómo probar la seguridad del canal con herramientas como Wireshark o mitmproxy y qué evidencias capturar para la memoria y la corrección. Incluye cómo demostrar que los datos de identificación no viajan en claro.

**Prompt 77.** Explica cómo documentar en la memoria las decisiones de cifrado y autenticación con justificación técnica, incluyendo el algoritmo elegido y por qué cumple el requisito algoritmo elegido justificado en la memoria.

**Prompt 78.** Diseña un test de integración que verifique que un mensaje cifrado con la clave correcta se descifra y uno con clave incorrecta se rechaza. Debe mostrar el error en WM_WS_E, Front y WM_Central, y explicar cómo se recupera el sistema.

**Prompt 79.** Propón cómo auditar la acción restaurar claves indicando quién la ejecutó, con operario, IP y timestamp, y cómo se refleja en el Front y en la memoria.

**Prompt 80.** Explica cómo cumplir el principio de mínimo privilegio en el acceso a WM_Registry y a API_Central, y cómo lo demostrarías en la corrección, por ejemplo con Postman usando credenciales válidas e inválidas.

**Prompt 81.** Diseña la estructura de un proyecto, por ejemplo Node.js con Express o Python con FastAPI, para WM_Registry con HTTPS y Docker, de modo que se despliegue en Railway sin IDE y cumpla el requisito de despliegue con Docker.

**Prompt 82.** Escribe el pseudocódigo del endpoint de alta de WS: validación, generación de credenciales con hash y salt, persistencia, respuesta y evento de auditoría. Incluye el caso de WS duplicada.

**Prompt 83.** Escribe el pseudocódigo del endpoint de baja de WS y qué hacer con la clave simétrica asociada y con el estado en Central. Incluye el evento de auditoría.

**Prompt 84.** Escribe el pseudocódigo del endpoint de autenticación de WS y cómo devuelve las credenciales, es decir el token caducable, de forma segura. Incluye el caso de WS no registrada.

**Prompt 85.** Propón el esquema SQLite de WM_Registry con la tabla ws y sus campos: id, ciudad, lat, lon, token_hash, salt, estado, created_at y expires_at. Incluye índices y restricciones de unicidad.

**Prompt 86.** Explica cómo evitar duplicados en el alta, es decir, que la misma WS se registre dos veces, qué código HTTP devolver y cómo se refleja en el Front y en la auditoría.

**Prompt 87.** Diseña la validación de localización en el alta, con ciudad válida y coordenadas, y cómo se mapea a la consulta de OpenWeather. Explica qué ocurre si la ciudad no es válida.

**Prompt 88.** Propón cómo el Registry notifica a la Central que una WS se ha registrado, o si la Central consulta bajo demanda. Explica cómo se mantiene la consistencia si Registry no está disponible, pensando en resiliencia.

**Prompt 89.** Explica cómo el Registry puede comprobar que la WS está viva tras el registro, por ejemplo con heartbeat, que es opcional, y cómo afectaría a la resiliencia y a la evaluación de caídas.

**Prompt 90.** Diseña la respuesta de error para WS no registrada intenta autenticarse y su evento de auditoría. Incluye el mensaje que recibe la WS y cómo se muestra en el Front.

**Prompt 91.** Propón cómo gestionar la baja de una WS que está actualmente activa o regando, y cómo se refleja en el dashboard y en la auditoría.

**Prompt 92.** Explica cómo el Registry protege las credenciales en reposo, con hash y salt y nunca en claro, y cómo verificar que no aparecen en el repositorio ni en las capturas de la memoria.

**Prompt 93.** Diseña un test unitario para el endpoint de alta, con caso feliz y caso duplicado, y otro para la autenticación fallida. Indica qué se verifica en cada caso.

**Prompt 94.** Diseña un test de integración que verifique el canal HTTPS entre WS y Registry y que los datos de identificación no viajan en claro, con evidencia capturable para la memoria.

**Prompt 95.** Propón cómo documentar la API de WM_Registry con OpenAPI o Swagger para la memoria y para que el profesor pueda probarla con Postman. Incluye ejemplos de peticiones y respuestas.

**Prompt 96.** Explica cómo desplegar WM_Registry en Railway o AWS Labs con HTTPS y Docker, y qué variables de entorno necesita. Incluye cómo se configura el certificado.

**Prompt 97.** Propón cómo configurar el certificado autofirmado en el despliegue cloud y cómo confiar en él desde el PC de laboratorio. Documenta el paso a paso como parte de la guía de despliegue.

**Prompt 98.** Diseña el flujo de WS solicita baja y cómo se refleja en el dashboard del Front y en el log de auditoría. Incluye qué mensaje se muestra.

**Prompt 99.** Explica cómo el Registry puede limitar el número de intentos de alta o autenticación por IP, es decir rate limiting, y por qué es relevante para la seguridad y para la auditoría de intentos fallidos.

**Prompt 100.** Redacta la sección de la memoria dedicada a WM_Registry: descripción, endpoints, seguridad, evidencias y capturas. Incluye una tabla de trazabilidad requisito, implementación y evidencia.

**Prompt 101.** Diseña la modificación de WM_Central para consumir la API de WM_W y recibir alertas climáticas, y para notificar a API_Central el estado actualizado. Explica cómo se refleja en el Front.

**Prompt 102.** Propón el endpoint de API_Central que WM_W usará para notificar alerta y cancelación, con su cuerpo JSON y códigos de respuesta. Incluye cómo se identifica la alerta para poder cancelarla.

**Prompt 103.** Escribe el pseudocódigo del manejador de alerta climática en Central: identificar WS afectadas, enviar parada, cambiar estado, registrar auditoría y notificar a API_Central.

**Prompt 104.** Explica cómo Central debe gestionar una WS que está regando cuando llega la alerta: finalizar con normalidad y luego fuera de servicio, mostrando el mensaje en el Front y auditando el evento.

**Prompt 105.** Diseña el manejador de cancelación de alerta y la restauración de la WS. Incluye el mensaje de restauración en los módulos afectados y el evento de auditoría correspondiente.

**Prompt 106.** Propón cómo Central verifica que una WS que se autentica está registrada en WM_Registry, por consulta o caché local, y qué ocurre si Registry no está disponible, pensando en resiliencia: el riego debe poder continuar.

**Prompt 107.** Diseña el flujo de autenticación WS a Central y la entrega de la clave simétrica única. Incluye el evento de auditoría de autenticación exitosa y explica cómo se evita replay.

**Prompt 108.** Explica cómo Central genera y almacena la clave simétrica única por WS, con generación aleatoria y almacenamiento seguro nunca en código, y cómo se verifica que no está en el repositorio.

**Prompt 109.** Diseña el endpoint de restaurar claves en API_Central: método, parámetros con ID de WS, efecto de borrar claves y dejar la WS fuera de servicio, respuesta y evento de auditoría. Explica cómo se refleja en el Front.

**Prompt 110.** Explica cómo Central notifica a la WS afectada que su clave ha sido invalidada, o simplemente rechaza sus mensajes, y cómo se muestra el error en WM_WS_E, Front y WM_Central. Incluye el mensaje Mensajes con WM_Central no comprensibles.

**Prompt 111.** Diseña el mecanismo de cifrado y descifrado de mensajes en Central con la clave única por WS. Incluye nonce o contador anti-replay y explica cómo se detecta una clave incorrecta.

**Prompt 112.** Propón cómo Central gestiona mensajes recibidos de una WS cuya clave no coincide, con rechazo, auditoría y mensaje Mensajes con WM_Central no comprensibles. Explica cómo se recupera cuando la clave vuelve a ser correcta.

**Prompt 113.** Diseña el endpoint de API_Central para consultar el estado de las WS: id, ciudad, estado, token enmascarado, clima y alertas activas. Indica qué datos se enmascaran por seguridad.

**Prompt 114.** Diseña el endpoint de API_Central para consultar operarios FO y riegos en curso. Explica cómo se refleja la caída de un FO, pensando en resiliencia: el resto del sistema sigue operativo.

**Prompt 115.** Diseña el endpoint de API_Central para consultar mensajes de error y mensajes de WM_W, y cómo se muestran en el Front de forma controlada.

**Prompt 116.** Propón cómo API_Central expone el clima actual de cada WS, obtenido de WM_W, y las alertas activas. Explica cómo se actualiza cada 4 segundos sin sobrecargar OpenWeather.

**Prompt 117.** Explica cómo estructurar la respuesta de API_Central para que el Front la consuma eficientemente, por ejemplo con un endpoint /dashboard agregado, y soporte múltiples navegadores simultáneos, tal como exige la guía.

**Prompt 118.** Diseña el log de auditoría en Central: dónde se almacena, en SQLite o archivo, su formato y cómo se consulta desde API_Central o el Front. Incluye cómo se garantiza su persistencia en Railway.

**Prompt 119.** Propón cómo auditar el evento restaurar claves y mostrarlo en el dashboard, incluyendo quién y desde dónde se ejecutó, y cómo se refleja en la memoria.

**Prompt 120.** Explica cómo Central debe comportarse si WM_W no responde o devuelve error, aplicando degradación elegante, y qué mensaje mostrar: Imposible acceder al clima. Conexión con OpenWeather no disponible. Debe cumplir el requisito de resiliencia.

**Prompt 121.** Diseña la integración de Central con Kafka, si se usa, para mensajes cifrados con WS. Incluye configuración de SSL/TLS, SASL y ACL, como punto extra de la guía.

**Prompt 122.** Propón cómo Central reconcilia el estado de WS con WM_Registry si hay discrepancias, por ejemplo una WS dada de baja. Explica cómo se refleja en el Front y en la auditoría.

**Prompt 123.** Diseña un test de integración del flujo completo: registro, autenticación, clave, mensaje cifrado, respuesta y auditoría. Indica qué se verifica en cada paso y qué evidencia se captura.

**Prompt 124.** Diseña un test que verifique que tras restaurar claves la WS queda fuera de servicio hasta reautenticarse, que el error se muestra en WM_WS_E, Front y WM_Central, y cómo se recupera el sistema.

**Prompt 125.** Propón cómo Central expone métricas o healthcheck para el despliegue en Railway y cómo se usa en la corrección para demostrar que la parte Cloud está funcionando.

**Prompt 126.** Explica cómo desplegar WM_Central, API_Central y SQLite en Railway y qué variables de entorno necesita. Incluye la URL de WM_Registry y la API key de OpenWeather, y cómo se documenta en la guía de despliegue.

**Prompt 127.** Propón cómo gestionar la persistencia de SQLite en Railway, con volumen y backups, y cómo evitar pérdida de datos de auditoría. Explica cómo se verifica en la corrección.

**Prompt 128.** Explica cómo Central puede escalar si hay muchas WS, que es opcional, y qué limitaciones tendría SQLite. Indica cómo se refleja en la escalabilidad evaluada, con posibilidad de desplegar tantas instancias como el profesor requiera.

**Prompt 129.** Redacta la sección de la memoria dedicada a WM_Central y API_Central. Incluye diagramas de secuencia, decisiones de diseño y evidencias de seguridad y resiliencia.

**Prompt 130.** Prepara una lista de capturas de pantalla necesarias para evidenciar el funcionamiento de Central y API_Central. Incluye errores controlados, restauración de claves y recuperación tras caída.

**Prompt 131.** Diseña la estructura de WM_W: menú para ciudades y API_KEY, bucle cada 4 segundos, cliente HTTP para OpenWeather, cliente para API_Central y Docker para el PC de laboratorio, cumpliendo el requisito de despliegue con Docker sin IDE.

**Prompt 132.** Escribe el pseudocódigo de la consulta a OpenWeather por ciudad y el parseo de main.temp en Kelvin y weather[].main para lluvia. Incluye cómo se manejan errores de respuesta.

**Prompt 133.** Explica cómo convertir la temperatura de Kelvin a Celsius y el umbral de 0 grados, y cómo se documenta en la memoria la lógica de decisión.

**Prompt 134.** Propón cómo detectar lluvia en la respuesta JSON, con el campo weather[].main y rain, y qué condiciones considerar para la alerta. Incluye casos límite como nieve o tormenta.

**Prompt 135.** Diseña el formato de la notificación de alerta a API_Central con ciudad, WS, motivo de frío o lluvia y temperatura. Diseña también el de cancelación, incluyendo cómo se identifica la alerta para poder cancelarla.

**Prompt 136.** Explica cómo evitar notificar la misma alerta repetidamente cada 4 segundos, usando deduplicación o estado, y cómo se refleja en el Front y en la auditoría.

**Prompt 137.** Propón cómo el menú permite añadir o modificar ciudades sin reiniciar y cómo se refleja en el bucle de consulta. Debe cumplir el requisito de la guía: las ciudades donde se ubican las WS podrán ser cambiadas a voluntad en tiempo de ejecución en WM_W, sin reiniciar ninguna parte del sistema.

**Prompt 138.** Explica cómo respetar el rate limit de OpenWeather Free, que son 60 llamadas por minuto, con consultas cada 4 segundos por ciudad. Propón caché o agrupación de ciudades para no exceder el límite.

**Prompt 139.** Diseña un mecanismo de caché o agrupación de ciudades para no exceder el límite y explica cómo se documenta en la memoria como decisión de diseño.

**Prompt 140.** Propón cómo gestionar errores de OpenWeather, como timeout, 401 por API key inválida o 429 por rate limit. Indica qué mensaje mostrar: Imposible acceder al clima. Conexión con OpenWeather no disponible. Debe cumplir el requisito de errores.

**Prompt 141.** Diseña un test unitario para la lógica de decisión alerta si temp menor que 0 o llueve, y otro para la deduplicación de alertas. Indica qué se verifica en cada caso.

**Prompt 142.** Diseña un test de integración con un mock de OpenWeather para no depender de la red en pruebas, y explica cómo se documenta en la memoria.

**Prompt 143.** Explica cómo desplegar WM_W en el PC de Laboratorio 1 con Docker y cómo configurar la API key de forma segura, con archivo o menú y no en código.

**Prompt 144.** Propón cómo WM_W sabe qué WS están en cada ciudad, por consulta a API_Central o archivo de configuración, y cómo se actualiza sin reiniciar.

**Prompt 145.** Explica cómo documentar en la memoria el uso de OpenWeather y adjuntar evidencia de la API key sin exponerla.

**Prompt 146.** Diseña la interfaz de consola de WM_W para mostrar el clima actual, las alertas activas y los errores controlados.

**Prompt 147.** Propón cómo simular condiciones adversas para pruebas, con mock o con una ciudad de clima conocido, y cómo se demuestra en la corrección.

**Prompt 148.** Explica cómo WM_W puede recuperarse si API_Central no está disponible temporalmente, pensando en resiliencia, y qué mensaje mostrar.

**Prompt 149.** Diseña el flujo de ciudad añadida o modificada en tiempo de ejecución y cómo se refleja en las notificaciones a Central sin reiniciar.

**Prompt 150.** Redacta la sección de la memoria dedicada a WM_W y prepara capturas de pantalla del menú, consultas y alertas.

**Prompt 151.** Diseña la nueva opción de menú en WM_WS_M para registrarse en WM_Registry de forma segura, y la de autenticación en Central.

**Prompt 152.** Escribe el pseudocódigo del flujo de registro: petición HTTPS, recepción de credenciales con token caducable y almacenamiento seguro.

**Prompt 153.** Diseña el flujo de autenticación posterior con Central y la recepción de la clave simétrica única.

**Prompt 154.** Explica cómo WM_WS_M pasa la clave simétrica a WM_WS_E de forma segura, con memoria compartida, archivo protegido o IPC, y cómo evitar que se exponga en logs.

**Prompt 155.** Propón cómo almacenar localmente las credenciales y la clave simétrica, con archivo de permisos restringidos o variables de entorno, y cómo se verifica que no residen en el código.

**Prompt 156.** Diseña el manejo de la opción restaurar claves: cómo WM_WS_M detecta que debe reautenticarse y qué mensaje muestra.

**Prompt 157.** Explica cómo WM_WS_M reintenta la autenticación tras una restauración de claves y cómo se refleja la recuperación en el Front.

**Prompt 158.** Diseña el cifrado de mensajes en WM_WS_E antes de enviarlos a Central: qué se cifra, con qué clave, con qué algoritmo y con qué nonce.

**Prompt 159.** Diseña el descifrado de mensajes en WM_WS_E si Central responde cifrado, y cómo se manejan errores de descifrado.

**Prompt 160.** Propón cómo gestionar la parada de riego por alerta climática: finalizar el riego en curso y pasar a fuera de servicio, con mensaje en el Front.

**Prompt 161.** Explica cómo WM_WS_E notifica a Central que ha finalizado el riego y ha pasado a fuera de servicio, y cómo se audita.

**Prompt 162.** Diseña la restauración de la WS cuando llega la cancelación de alerta desde Central y cómo se muestra el mensaje de restauración.

**Prompt 163.** Propón cómo WM_WS_M muestra en su menú el estado actual, que puede ser registrada, autenticada, activa, fuera de servicio o bloqueada, y los errores controlados.

**Prompt 164.** Diseña un test de integración del flujo registro, autenticación, cifrado, envío, respuesta y auditoría.

**Prompt 165.** Diseña un test que verifique que una WS no registrada no puede autenticarse en Central y recibe la denegación correspondiente.

**Prompt 166.** Explica cómo desplegar varias WS en el PC de Laboratorio 2 con Docker y cómo aislar sus claves y credenciales, permitiendo desplegar tantas instancias como el profesor requiera.

**Prompt 167.** Propón cómo simular una fuga o incidencia para probar la auditoría y cómo se refleja en el Front.

**Prompt 168.** Explica cómo documentar en la memoria el flujo de seguridad de la WS con diagramas y capturas de Wireshark.

**Prompt 169.** Prepara capturas de pantalla del menú de WM_WS_M, de los logs de cifrado y de los errores controlados.

**Prompt 170.** Redacta la sección de la memoria dedicada a WM_WS_M y WM_WS_E, incluyendo el flujo de registro, autenticación y cifrado.

**Prompt 171.** Propón la estructura de un proyecto Node.js sencillo para el Front que consuma API_Central y se despliegue en Railway con Docker.

**Prompt 172.** Diseña el layout del dashboard con secciones para WS, operarios, riegos en curso, errores, mensajes WM_W, clima y alertas.

**Prompt 173.** Escribe el pseudocódigo del polling al endpoint /dashboard de API_Central cada N segundos, asegurando múltiples navegadores simultáneos.

**Prompt 174.** Propón cómo mostrar el estado de cada WS con colores, según sea registrada, activa, fuera de servicio o bloqueada, y la localización.

**Prompt 175.** Explica cómo mostrar el token de una WS de forma enmascarada sin exponerlo, cumpliendo el requisito de visualización de token.

**Prompt 176.** Diseña la vista de alertas climáticas activas con ciudad, temperatura, WS afectadas y mensajes de WM_W.

**Prompt 177.** Diseña la vista de mensajes de WM_W, histórico o últimos N, y cómo se refleja la cancelación de alerta.

**Prompt 178.** Propón cómo mostrar los riegos en curso con WS, operario, duración y estado, y cómo se actualiza al finalizar por alerta.

**Prompt 179.** Explica cómo el Front puede mostrar el log de auditoría reciente, últimos eventos, de forma legible, incluyendo IP y acción.

**Prompt 180.** Diseña un mecanismo para que el Front muestre errores de conexión con API_Central sin romperse, con el mensaje Imposible conectar con API_Central, y se recupere al restituirse el servicio.

**Prompt 181.** Propón cómo desplegar el Front en Railway o AWS Labs y cómo configurar la URL de API_Central sin parámetros fijos en código.

**Prompt 182.** Explica cómo asegurar que el Front no acceda directamente a WM_Registry ni a la BD, y que toda la información la obtiene mediante peticiones a API_Central.

**Prompt 183.** Diseña un test manual o automatizado del dashboard con datos simulados, incluyendo estados de error y restauración de claves.

**Prompt 184.** Prepara capturas de pantalla del dashboard en distintos estados: normal, alerta, WS bloqueada, WS fuera de servicio y errores controlados.

**Prompt 185.** Redacta la sección de la memoria dedicada al Front, incluyendo capturas de múltiples navegadores simultáneos.

**Prompt 186.** Elabora la guía de despliegue paso a paso para Railway o AWS Labs: WM_Central, API_Central, SQLite, Kafka, Front y WM_Registry, con Docker y sin IDE.

**Prompt 187.** Elabora la guía de despliegue para el PC de Laboratorio 1: WM_FO y WM_W, con Docker y variables de entorno.

**Prompt 188.** Elabora la guía de despliegue para el PC de Laboratorio 2: WM_WS_M y WM_WS_E, con Docker y configuración de certificados.

**Prompt 189.** Diseña un checklist de verificación end-to-end para la corrección: qué probar y en qué orden, coincidiendo con los pasos de la memoria.

**Prompt 190.** Propón un plan de pruebas de seguridad: canal cifrado, autenticación fallida, restauración de claves, MITM simulado y clave incorrecta en un extremo.

**Prompt 191.** Diseña un plan de pruebas de resiliencia: caída de Central, caída de WM_W, caída de OpenWeather, caída de Registry, caída del Front y pérdida de clave. Explica cómo se recupera el sistema reiniciando el mínimo número de módulos.

**Prompt 192.** Explica cómo capturar evidencias, logs, capturas y Wireshark, para cada requisito de la Guía de corrección y cómo organizarlas en la memoria.

**Prompt 193.** Redacta la portada y estructura de la memoria según los entregables exigidos: portada, informe descriptivo de componentes, código fuente, guía de despliegue paso a paso y capturas de funcionamiento integrado.

**Prompt 194.** Propón cómo documentar en la memoria los prompts de IA utilizados y su propósito, cumpliendo el requisito de uso responsable de la IA y el repositorio GitHub.

**Prompt 195.** Explica cómo justificar técnicamente la elección del algoritmo de cifrado simétrico en la memoria, incluyendo comparativa y decisión.

**Prompt 196.** Diseña una tabla de trazabilidad requisito, implementación y evidencia, con captura o test, para la memoria, cubriendo despliegue, funcionamiento base, seguridad, resiliencia y general.

**Prompt 197.** Propón cómo organizar el código fuente entregado: repositorio UA_SD, README.md, Nombres.txt, carpetas WM_Central, WM_WS, WM_FO, nuevos módulos, prompts y acceso al profesor.

**Prompt 198.** Explica cómo preparar la defensa oral: qué demostrar en vivo, como despliegue cloud ya funcionando, despliegue en laboratorios, registro, autenticación, cifrado, alerta climática, restauración de claves, caída y recuperación, y en qué orden.

**Prompt 199.** Diseña una lista de preguntas que el profesor podría hacer sobre el código y prepara respuestas basadas en tu implementación real. Incluye por qué elegiste cada tecnología y cómo funciona cada flujo de seguridad.

**Prompt 200.** Redacta una reflexión final sobre el uso responsable de la IA en esta práctica: qué te ayudó a aprender, qué tuviste que corregir, cómo garantizas el dominio absoluto del código entregado y cómo cumpliste con la guía de corrección en despliegue completo, seguridad, resiliencia y memoria.

**Prompt 201.** Explica en profundidad qué es una arquitectura SOA y en qué se diferencia de una arquitectura de microservicios, y cómo se refleja SOA en el diseño de esta práctica con los servicios WM_Central, WM_Registry, WM_W, API_Central y Front.

**Prompt 202.** Explica qué es REST, qué restricciones arquitectónicas impone, como cliente-servidor, stateless, cacheable, interfaz uniforme, sistema por capas y código bajo demanda, y cómo las cumple tu API_Central y tu WM_Registry.

**Prompt 203.** Compara los métodos HTTP GET, POST, PUT, DELETE y PATCH, indicando cuándo usarías cada uno en los endpoints de WM_Registry y API_Central y por qué.

**Prompt 204.** Explica qué son los códigos de estado HTTP de las familias 2xx, 3xx, 4xx y 5xx, y justifica qué códigos usarías en los casos de WS no registrada, no autenticada, bloqueada, fuera de servicio y error interno.

**Prompt 205.** Explica qué es un token caducable, ya sea JWT o token opaco con expiración, cómo se estructura, cómo se valida en Central y por qué la guía exige que las credenciales entregadas por el Registry sean caducables.

**Prompt 206.** Explica qué es el cifrado simétrico frente al asimétrico, pon ejemplos de cada uno y justifica por qué la práctica pide cifrado simétrico en el canal Central-WS y canal seguro, con TLS o RSA, en el canal Registry-WS.

**Prompt 207.** Explica qué es TLS o HTTPS, cómo funciona el handshake, qué papel juegan los certificados y las autoridades de certificación, y por qué un certificado autofirmado es aceptable en un entorno de laboratorio pero no en producción.

**Prompt 208.** Explica qué es un ataque MITM, cómo se realiza, qué consecuencias tiene en un sistema de riego y cómo lo mitigan el cifrado simétrico con clave única por WS y el canal TLS.

**Prompt 209.** Explica qué es un nonce y un timestamp en protocolos de autenticación, y cómo evitan ataques de replay o repetición en la autenticación WS a Central.

**Prompt 210.** Explica qué es un hash criptográfico, qué propiedades tiene, como unidireccional, resistente a colisiones y efecto avalancha, y por qué se usa con salt para almacenar credenciales en WM_Registry en lugar de guardarlas en claro.

**Prompt 211.** Explica qué es un código de autenticación de mensajes, MAC o HMAC, y qué aporta frente a un cifrado sin integridad. Relaciónalo con AEAD, como AES-GCM o ChaCha20-Poly1305.

**Prompt 212.** Explica qué es la autenticación mutua o mutual TLS, cómo funciona y en qué se diferencia de la autenticación simple cliente-servidor. Relaciónalo con el canal Registry-WS y con la opción de certificado autofirmado de la WS.

**Prompt 213.** Explica qué es una PKI o Public Key Infrastructure, qué elementos la componen, como CA, certificados, CRL y OCSP, y cómo se aplicaría o no en este sistema si se usaran certificados autofirmados.

**Prompt 214.** Explica qué es la auditoría de seguridad, qué principios debe cumplir, como integridad, trazabilidad, no repudio y confidencialidad de los logs, y cómo se refleja en el log de auditoría de WM_Central.

**Prompt 215.** Explica qué es el principio de mínimo privilegio y cómo se aplica en este sistema: qué puede hacer una WS, qué puede hacer un FO, qué puede hacer el Front y qué puede hacer WM_W.

**Prompt 216.** Explica qué es un ataque de fuerza bruta y qué es el rate limiting, y cómo el rate limiting en WM_Registry contribuye a la seguridad y a la auditoría de intentos fallidos.

**Prompt 217.** Explica qué es SQLite, qué diferencias tiene con un SGBD cliente-servidor como PostgreSQL o MySQL, qué limitaciones tiene para concurrencia y escalabilidad, y por qué es adecuado o no para este proyecto.

**Prompt 218.** Explica qué es un broker de mensajes, como Kafka, RabbitMQ o MQTT, qué diferencias hay entre ellos y por qué la práctica menciona Kafka y colas o sockets como alternativas para la comunicación Central-WS.

**Prompt 219.** Explica qué es un topic de Kafka, qué es un productor y un consumidor, qué es un grupo de consumidores y cómo se relaciona con la comunicación entre WM_Central y las WS.

**Prompt 220.** Explica qué son SSL/TLS, SASL y ACL en Kafka, para qué sirve cada uno, cifrado, autenticación y autorización, y cómo se combinan para asegurar un broker.

**Prompt 221.** Explica qué es un socket TCP, qué diferencias hay con un socket UDP y con una conexión HTTP, y por qué la autenticación WS a Central se hace por sockets, o API REST opcionalmente.

**Prompt 222.** Explica qué es la resiliencia en sistemas distribuidos, qué diferencia hay entre tolerancia a fallos y alta disponibilidad, y cómo se refleja en la evaluación de resiliencia de la guía, donde cada fallo solo invalida el servicio del componente caído.

**Prompt 223.** Explica qué es la degradación elegante o graceful degradation y pon ejemplos concretos en este sistema: caída de WM_W, caída de API_Central, caída del Front y caída de WM_Registry.

**Prompt 224.** Explica qué es el patrón de reintentos con backoff exponencial, cómo se aplica en WM_WS_M al reconectar con Central y por qué es mejor que reintentar en bucle cerrado.

**Prompt 225.** Explica qué es un healthcheck y un endpoint de métricas, cómo se usa en Railway o AWS para detectar componentes caídos y cómo se relaciona con la recuperación automática.

**Prompt 226.** Explica qué es Docker, qué diferencia hay entre imagen y contenedor, qué es un Dockerfile y un docker-compose, y por qué la guía exige desplegar los módulos de laboratorio con Docker sin IDE.

**Prompt 227.** Explica qué es el despliegue en la nube, con PaaS como Railway e IaaS como AWS EC2, qué diferencias hay entre ellos y por qué la práctica exige un despliegue mixto, con Cloud y dos PCs de laboratorio.

**Prompt 228.** Explica qué es una variable de entorno y un gestor de secretos, y por qué las claves, como la API key de OpenWeather, las claves simétricas y las credenciales, no deben residir en el código ni en el repositorio.

**Prompt 229.** Explica qué es la arquitectura cliente-servidor y qué papel juegan el Front como cliente web, API_Central como servidor de API y WM_Central como servidor de lógica en este sistema.

**Prompt 230.** Explica qué es una API REST pública y qué implicaciones de seguridad tiene, como CORS, rate limiting, autenticación y exposición de datos. Indica cómo lo aplicas en API_Central para que el Front pueda consumirla desde cualquier navegador.

**Prompt 231.** Explica qué es JSON, por qué se usa en las APIs REST y en el log de auditoría, y qué diferencias hay con XML y con JSON Lines para logs estructurados.

**Prompt 232.** Explica qué es la trazabilidad requisito, implementación y evidencia y por qué es importante en una memoria de prácticas y en una auditoría de seguridad. Relaciónalo con la tabla de trazabilidad que debes incluir.

**Prompt 233.** Explica cómo se relacionan los conceptos de SOA, REST, seguridad, con cifrado, autenticación y auditoría, y resiliencia en el diseño completo de esta práctica.

**Prompt 234.** Revisa que el operario pueda pedir un riego indicando el identificador de la estación y la duración. Comprueba que Central recibe la petición y que el Engine correspondiente ejecuta el riego.

**Prompt 235.** Quiero comprobar que cuando un FO pide un riego a una estación que no está disponible, Central lo rechaza y le muestra un mensaje con el motivo.

**Prompt 236.** Revisa cómo se calcula el agua consumida durante un riego. Comprueba que los litros registrados corresponden al caudal y al tiempo que ha estado abierta la válvula.

**Prompt 237.** Comprueba que, cuando termina un riego, el Engine cierra la válvula, comunica la finalización a Central y la estación vuelve a estar disponible, siempre que no haya otra incidencia.

**Prompt 238.** Quiero que compruebes qué pasa si un operario se desconecta mientras hay un riego en curso. El riego debería seguir hasta terminar sin depender de que el FO siga conectado.

**Prompt 239.** Revisa que, al detener el Monitor de una WS, Central detecte su desconexión y actualice bien el estado de la estación.

**Prompt 240.** Comprueba qué ocurre cuando se detiene el Engine de una estación. Central debe detectar la incidencia y evitar que se inicien nuevos riegos mientras no esté recuperado.

**Prompt 241.** Revisa la simulación de fugas del Engine. Cuando ponemos el sensor en KO, Central debe recibir la incidencia y la estación debe pasar al estado correspondiente.

**Prompt 242.** Comprueba que, al volver a poner el sensor en OK, la estación se recupera correctamente. Ten en cuenta que podría seguir fuera de servicio si existe otro bloqueo.

**Prompt 243.** Revisa que una incidencia en WS-02 no afecte al funcionamiento de WS-01. Quiero comprobar que las estaciones siguen funcionando de forma independiente.

**Prompt 244.** Comprueba que la comunicación entre el Monitor y WM_Registry usa HTTPS y que las credenciales de las estaciones no se transmiten en claro.

**Prompt 245.** Quiero que pruebes qué ocurre cuando una estación que no está registrada intenta autenticarse en Central. La autenticación debe ser rechazada y el error debe quedar registrado.

**Prompt 246.** Revisa que, cuando una estación se registra correctamente, Registry le entrega sus credenciales y el Monitor puede usarlas después para autenticarse en Central.

**Prompt 247.** Comprueba que, después de autenticarse, cada WS recibe su propia clave simétrica. Las claves de dos estaciones diferentes no deben ser iguales.

**Prompt 248.** Revisa que los mensajes intercambiados entre Central y las estaciones mediante Kafka estén cifrados. No quiero que las órdenes de riego se envíen en texto plano.

**Prompt 249.** Quiero simular que la clave simétrica de una WS cambia solo en uno de los extremos. Comprueba que se detecta el error de comunicación y que aparece un mensaje comprensible.

**Prompt 250.** Comprueba que, después de restaurar la clave simétrica correcta, la estación puede volver a comunicarse con Central sin tener que reiniciar todo el sistema.

**Prompt 251.** Revisa la revocación de claves desde Central. Cuando revocamos las claves de una estación, esta debe quedar fuera de servicio y necesitar una nueva autenticación para recuperarse.

**Prompt 252.** Comprueba que los logs de autenticación y cifrado no muestran las claves privadas, los tokens completos ni otros datos sensibles. Si necesitamos identificar una clave, podemos mostrar su huella.

**Prompt 253.** Hemos detectado que WM_Registry puede bloquearse cuando un cliente abre una conexión TCP pero no termina la negociación TLS. Investiga el problema y corrígelo para que las demás conexiones puedan seguir funcionando.

**Prompt 254.** Añade un timeout para las conexiones TLS del Registry. Si un cliente no completa la negociación, debe cerrarse esa conexión sin bloquear todo el servicio.

**Prompt 255.** Revisa si el servidor TLS de Central tiene el mismo problema que Registry. Comprueba que una conexión incompleta no impide que otras estaciones se autentiquen.

**Prompt 256.** Crea una prueba que abra conexiones TLS incompletas contra Registry y compruebe que los clientes legítimos siguen pudiendo hacer peticiones HTTPS.

**Prompt 257.** Comprueba que los eventos de autenticación, revocación, errores de cifrado y cambios de estado se guardan en la auditoría con fecha, IP, acción y descripción.

**Prompt 258.** Revisa que WM_W consulte OpenWeather cada 4 segundos, como exige el enunciado. Comprueba que los tiempos de espera y los reintentos no hacen que se incumpla ese intervalo.

**Prompt 259.** Comprueba que WM_W detecta correctamente cuando está lloviendo en la ciudad de una estación y envía la alerta correspondiente a Central mediante API_Central.

**Prompt 260.** Quiero comprobar que cuando la temperatura baja de 0 grados, la estación afectada pasa a fuera de servicio y no puede comenzar nuevos riegos.

**Prompt 261.** Revisa qué ocurre cuando empieza a llover mientras una estación está regando. El riego actual debe terminar con normalidad y la estación debe quedar fuera de servicio después.

**Prompt 262.** Comprueba que, cuando el clima vuelve a ser favorable, WM_W comunica la cancelación de la alerta y Central recupera la disponibilidad de la estación si no tiene otra incidencia.

**Prompt 263.** Quiero poder cambiar la ciudad de una WS desde el menú de WM_W sin reiniciar ningún componente. Comprueba que el cambio se aplica a las siguientes consultas meteorológicas.

**Prompt 264.** Durante las pruebas aparecen errores de OpenWeather que desaparecen unos segundos después. Revisa si se deben a la conexión, a los timeouts o a peticiones que se están solapando.

**Prompt 265.** Comprueba que WM_W no envía varias peticiones simultáneas para la misma ciudad cuando una consulta anterior todavía no ha terminado.

**Prompt 266.** Hemos observado mensajes de que API_Central no está disponible, seguidos inmediatamente de mensajes de recuperación. Revisa si las respuestas de distintos ciclos se están procesando desordenadas.

**Prompt 267.** Comprueba que Central distingue correctamente entre una caída de OpenWeather y una caída del propio WM_W. Si OpenWeather no responde, no debería aparecer que WM_W está desconectado cuando sigue funcionando.

**Prompt 268.** Revisa que, cuando falla OpenWeather, Central conserva el último clima válido y no interrumpe indebidamente los riegos que pueden seguir ejecutándose.

**Prompt 269.** Comprueba que las recuperaciones meteorológicas quedan registradas en auditoría, incluso si el aviso de recuperación y el nuevo dato meteorológico llegan casi al mismo tiempo.

**Prompt 270.** Tenemos varias WS ubicadas en la misma ciudad. Comprueba que WM_W hace una sola consulta a OpenWeather por ciudad y utiliza ese resultado para todas las estaciones correspondientes.

**Prompt 271.** Ajusta las ciudades por defecto a Madrid, Sevilla y Valencia para las 20 WS. Comprueba que el número de consultas se mantiene por debajo del límite gratuito sin cambiar el intervalo de 4 segundos.

**Prompt 272.** Revisa que el Front obtenga la información del sistema mediante API_Central y que muestre correctamente los estados de las estaciones.

**Prompt 273.** Quiero comprobar que podemos abrir el Front en varios navegadores al mismo tiempo y que todos reciben los cambios de estado sin interferir entre sí.

**Prompt 274.** He visto que, cuando una estación tiene una fuga, el Front la muestra en rojo. Comprueba que también actualiza correctamente su estado cuando se resuelve la avería.

**Prompt 275.** En la consola de mensajes de Central, cuando intento desplazarme hacia arriba, el scroll vuelve automáticamente al final. Corrígelo para que pueda consultar mensajes anteriores sin perder mi posición.

**Prompt 276.** Comprueba que, cuando estoy leyendo eventos antiguos del Front, las actualizaciones automáticas no hacen que la lista se vuelva a dibujar y cambie el mensaje que tengo delante.

**Prompt 277.** Quiero que los mensajes nuevos aparezcan automáticamente si estoy al final del historial, pero que el desplazamiento se mantenga si estoy consultando mensajes anteriores.

**Prompt 278.** La pestaña de auditoría solamente muestra 25 eventos. Modifícala para utilizar /api/audit y mostrar los últimos 100 eventos disponibles.

**Prompt 279.** Comprueba que la tabla de auditoría muestra correctamente la fecha, la hora, la IP, la entidad, la acción y la descripción de cada evento.

**Prompt 280.** Revisa qué ocurre si /api/audit deja de responder mientras tengo abierta la pestaña. Quiero que aparezca un aviso y que no desaparezcan inmediatamente los datos que ya estaban cargados.

**Prompt 281.** Durante las pruebas he visto que algunos mensajes de recuperación aparecen en rojo. Revisa cómo se clasifican los eventos y corrígelo para que una recuperación correcta se distinga de un error.

**Prompt 282.** Comprueba especialmente los mensajes como «Avería de fuga resuelta» o «Estado cambiado: FUGA a DISPONIBLE». Aunque contengan la palabra fuga, deberían mostrarse como recuperaciones.

**Prompt 283.** Revisa que las revocaciones de claves aparezcan en la sección de incidencias de seguridad del Front y no se pierdan por la forma en la que se filtran los eventos.

**Prompt 284.** Comprueba que los mensajes de recuperación de Registry, OpenWeather y las estaciones tienen el color correcto y no se contabilizan como errores activos.

**Prompt 285.** Amplía las posiciones del mapa para mostrar WS-17, WS-18, WS-19 y WS-20 sin que sus marcadores se solapen con los existentes.

**Prompt 286.** Quiero que lab.sh compruebe las conexiones con Central, Registry, API_Central y Kafka antes de arrancar los componentes del laboratorio. Si algo falla, debe indicar el motivo.

**Prompt 287.** Revisa que el script descargue los certificados públicos de AWS y compruebe su huella SHA-256 antes de utilizarlos, sin necesitar una clave SSH en los ordenadores del laboratorio.

**Prompt 288.** Comprueba que el script permite guardar el token meteorológico y la API key de OpenWeather sin mostrarlos por pantalla ni incluirlos en GitHub.

**Prompt 289.** Quiero que, si ejecuto dos veces ./deploy/lab.sh pc1 up, no se creen contenedores duplicados. Los que ya están funcionando deben seguir igual.

**Prompt 290.** Al ejecutar attach sobre un contenedor, el menú no aparece hasta que pulsamos Enter. Revisa el problema y corrígelo para que se muestre directamente al conectarnos.

**Prompt 291.** Mejora las descripciones de los menús de FO, Monitor, Engine y WM_W. Quiero que cada opción explique claramente para qué sirve, sin modificar los comandos que ya existen.

**Prompt 292.** Comprueba que podemos salir de un menú con Ctrl-P Ctrl-Q sin detener el contenedor. También quiero poder volver a conectarme después con attach.

**Prompt 293.** El profesor puede pedirnos 7 operarios y 5 estaciones en el momento de la corrección. Amplía el script para permitir indicar esas cantidades mediante parámetros sin modificar código.

**Prompt 294.** Comprueba que el script genera automáticamente los identificadores FO-01 a FO-20 y WS-01 a WS-20, y que no se repite ninguno.

**Prompt 295.** Para cada nueva estación WS, el script debe arrancar un Monitor y un Engine con el puerto correspondiente. Comprueba que no hay conflictos de puertos.

**Prompt 296.** Quiero poder pasar de 2 a 7 estaciones sin reiniciar las dos que ya estaban funcionando. El script debe crear únicamente las que faltan.

**Prompt 297.** Comprueba que podemos detener, iniciar y reiniciar un componente concreto desde el script, por ejemplo, el Engine de WS-03, sin afectar a las demás estaciones.

**Prompt 298.** Revisa que las credenciales y el estado del Engine se conserven después de detener o recrear un contenedor. No quiero que se pierdan al hacer un nuevo despliegue.

**Prompt 299.** Con 20 estaciones no tiene sentido abrir automáticamente 40 terminales. Modifica la opción terminals para poder elegir qué componentes queremos visualizar.

**Prompt 300.** Ejecuta las pruebas de Release 2 con un Kafka real, pero utiliza un entorno aislado para que los mensajes de prueba no interfieran con los componentes que ya tengo funcionando.

**Prompt 301.** Algunas pruebas de test_watering_flow.py fallan de forma intermitente. Investiga si existe una condición de carrera y corrige el problema sin limitarte a repetirlas hasta que pasen.

**Prompt 302.** Prepara una prueba de integración que despliegue 20 FO y 20 WS con Docker real, compruebe su autenticación y ejecute riegos simultáneos. Mide también el consumo de recursos y verifica que no se crean contenedores duplicados.

**Prompt 303.** Después de las correcciones, ejecuta la regresión completa y comprueba que no se han modificado los contenedores, las credenciales ni los datos existentes. Indícame qué pruebas han pasado y cuáles siguen pendientes.
