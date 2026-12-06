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

> **Nota:** los prompts de esta sección son una recopilación adaptada. Son redacciones reconstruidas a partir de nuestro proceso de desarrollo de la Release 2, no transcripciones literales de las conversaciones. Se agrupan por temas y conservan su numeración.

## 1. Funcionamiento de operarios y estaciones

**Prompt 1.** Revisa que el operario pueda solicitar un riego indicando el identificador de la estación y la duración. Comprueba que Central recibe la petición y que el Engine correspondiente ejecuta el riego.

**Prompt 2.** Quiero comprobar que cuando un FO solicita un riego a una estación que no está disponible, Central lo rechaza y le muestra un mensaje indicando el motivo.

**Prompt 3.** Revisa cómo se calcula el agua consumida durante un riego. Comprueba que los litros registrados corresponden al caudal y al tiempo durante el que ha estado abierta la válvula.

**Prompt 4.** Comprueba que, cuando termina un riego, el Engine cierra la válvula, comunica la finalización a Central y la estación vuelve a estar disponible, siempre que no exista otra incidencia.

**Prompt 5.** Quiero que compruebes qué pasa si un operario se desconecta mientras hay un riego en curso. El riego debería continuar hasta terminar sin depender de que el FO siga conectado.

**Prompt 6.** Revisa que, al detener el Monitor de una WS, Central detecte su desconexión y actualice correctamente el estado de la estación.

**Prompt 7.** Comprueba qué ocurre cuando se detiene el Engine de una estación. Central debe detectar la incidencia y evitar que se inicien nuevos riegos mientras no esté recuperado.

**Prompt 8.** Revisa la simulación de fugas del Engine. Cuando ponemos el sensor en KO, Central debe recibir la incidencia y la estación debe pasar al estado correspondiente.

**Prompt 9.** Comprueba que, al volver a poner el sensor en OK, la estación se recupera correctamente. Ten en cuenta que podría seguir fuera de servicio si existe otro bloqueo.

**Prompt 10.** Revisa que una incidencia en WS-02 no afecte al funcionamiento de WS-01. Quiero comprobar que las estaciones siguen funcionando de forma independiente.

## 2. Registro, autenticación y seguridad

**Prompt 11.** Comprueba que la comunicación entre el Monitor y WM_Registry utiliza HTTPS y que las credenciales de las estaciones no se transmiten en claro.

**Prompt 12.** Quiero que pruebes qué ocurre cuando una estación que no está registrada intenta autenticarse en Central. La autenticación debe ser rechazada y el error debe quedar registrado.

**Prompt 13.** Revisa que, cuando una estación se registra correctamente, Registry le entrega sus credenciales y el Monitor puede utilizarlas después para autenticarse en Central.

**Prompt 14.** Comprueba que, después de autenticarse, cada WS recibe su propia clave simétrica. Las claves de dos estaciones diferentes no deben ser iguales.

**Prompt 15.** Revisa que los mensajes intercambiados entre Central y las estaciones mediante Kafka estén cifrados. No quiero que las órdenes de riego se envíen en texto plano.

**Prompt 16.** Quiero simular que la clave simétrica de una WS cambia únicamente en uno de los extremos. Comprueba que se detecta el error de comunicación y que aparece un mensaje comprensible.

**Prompt 17.** Comprueba que, después de restaurar la clave simétrica correcta, la estación puede volver a comunicarse con Central sin tener que reiniciar todo el sistema.

**Prompt 18.** Revisa la revocación de claves desde Central. Cuando revocamos las claves de una estación, esta debe quedar fuera de servicio y necesitar una nueva autenticación para recuperarse.

**Prompt 19.** Comprueba que los logs de autenticación y cifrado no muestran las claves privadas, los tokens completos ni otros datos sensibles. Si necesitamos identificar una clave, podemos mostrar su huella.

**Prompt 20.** Hemos detectado que WM_Registry puede bloquearse cuando un cliente abre una conexión TCP pero no termina la negociación TLS. Investiga el problema y corrígelo para que las demás conexiones puedan seguir funcionando.

**Prompt 21.** Añade un timeout para las conexiones TLS del Registry. Si un cliente no completa la negociación, debe cerrarse esa conexión sin bloquear todo el servicio.

**Prompt 22.** Revisa si el servidor TLS de Central tiene el mismo problema que Registry. Comprueba que una conexión incompleta no impide que otras estaciones se autentiquen.

**Prompt 23.** Crea una prueba que abra conexiones TLS incompletas contra Registry y compruebe que los clientes legítimos siguen pudiendo hacer peticiones HTTPS.

**Prompt 24.** Comprueba que los eventos de autenticación, revocación, errores de cifrado y cambios de estado se guardan en la auditoría con fecha, IP, acción y descripción.

## 3. Meteorología y OpenWeather

**Prompt 25.** Revisa que WM_W consulte OpenWeather cada 4 segundos, como exige el enunciado. Comprueba que los tiempos de espera y los reintentos no hacen que se incumpla ese intervalo.

**Prompt 26.** Comprueba que WM_W detecta correctamente cuando está lloviendo en la ciudad de una estación y envía la alerta correspondiente a Central mediante API_Central.

**Prompt 27.** Quiero comprobar que cuando la temperatura baja de 0 °C, la estación afectada pasa a fuera de servicio y no puede comenzar nuevos riegos.

**Prompt 28.** Revisa qué ocurre cuando empieza a llover mientras una estación está regando. El riego actual debe terminar con normalidad y la estación debe quedar fuera de servicio después.

**Prompt 29.** Comprueba que, cuando el clima vuelve a ser favorable, WM_W comunica la cancelación de la alerta y Central recupera la disponibilidad de la estación si no tiene otra incidencia.

**Prompt 30.** Quiero poder cambiar la ciudad de una WS desde el menú de WM_W sin reiniciar ningún componente. Comprueba que el cambio se aplica a las siguientes consultas meteorológicas.

**Prompt 31.** Durante las pruebas aparecen errores de OpenWeather que desaparecen unos segundos después. Revisa si se deben a la conexión, a los timeouts o a peticiones que se están solapando.

**Prompt 32.** Comprueba que WM_W no envía varias peticiones simultáneas para la misma ciudad cuando una consulta anterior todavía no ha terminado.

**Prompt 33.** Hemos observado mensajes de que API_Central no está disponible, seguidos inmediatamente de mensajes de recuperación. Revisa si las respuestas de distintos ciclos se están procesando desordenadas.

**Prompt 34.** Comprueba que Central distingue correctamente entre una caída de OpenWeather y una caída del propio WM_W. Si OpenWeather no responde, no debería aparecer que WM_W está desconectado cuando sigue funcionando.

**Prompt 35.** Revisa que, cuando falla OpenWeather, Central conserva el último clima válido y no interrumpe indebidamente los riegos que pueden seguir ejecutándose.

**Prompt 36.** Comprueba que las recuperaciones meteorológicas quedan registradas en auditoría, incluso si el aviso de recuperación y el nuevo dato meteorológico llegan casi al mismo tiempo.

**Prompt 37.** Tenemos varias WS ubicadas en la misma ciudad. Comprueba que WM_W hace una sola consulta a OpenWeather por ciudad y utiliza ese resultado para todas las estaciones correspondientes.

**Prompt 38.** Ajusta las ciudades por defecto a Madrid, Sevilla y Valencia para las 20 WS. Comprueba que el número de consultas se mantiene por debajo del límite gratuito sin cambiar el intervalo de 4 segundos.

## 4. Front y API_Central

**Prompt 39.** Revisa que el Front obtenga la información del sistema mediante API_Central y que muestre correctamente los estados de las estaciones.

**Prompt 40.** Quiero comprobar que podemos abrir el Front en varios navegadores al mismo tiempo y que todos reciben los cambios de estado sin interferir entre sí.

**Prompt 41.** He visto que, cuando una estación tiene una fuga, el Front la muestra en rojo. Comprueba que también actualiza correctamente su estado cuando se resuelve la avería.

**Prompt 42.** En la consola de mensajes de Central, cuando intento desplazarme hacia arriba, el scroll vuelve automáticamente al final. Corrígelo para que pueda consultar mensajes anteriores sin perder mi posición.

**Prompt 43.** Comprueba que, cuando estoy leyendo eventos antiguos del Front, las actualizaciones automáticas no hacen que la lista se vuelva a dibujar y cambie el mensaje que tengo delante.

**Prompt 44.** Quiero que los mensajes nuevos aparezcan automáticamente si estoy al final del historial, pero que el desplazamiento se mantenga si estoy consultando mensajes anteriores.

**Prompt 45.** La pestaña de auditoría solamente muestra 25 eventos. Modifícala para utilizar `/api/audit` y mostrar los últimos 100 eventos disponibles.

**Prompt 46.** Comprueba que la tabla de auditoría muestra correctamente la fecha, la hora, la IP, la entidad, la acción y la descripción de cada evento.

**Prompt 47.** Revisa qué ocurre si `/api/audit` deja de responder mientras tengo abierta la pestaña. Quiero que aparezca un aviso y que no desaparezcan inmediatamente los datos que ya estaban cargados.

**Prompt 48.** Durante las pruebas he visto que algunos mensajes de recuperación aparecen en rojo. Revisa cómo se clasifican los eventos y corrígelo para que una recuperación correcta se distinga de un error.

**Prompt 49.** Comprueba especialmente los mensajes como «Avería de fuga resuelta» o «Estado cambiado: FUGA → DISPONIBLE». Aunque contengan la palabra fuga, deberían mostrarse como recuperaciones.

**Prompt 50.** Revisa que las revocaciones de claves aparezcan en la sección de incidencias de seguridad del Front y no se pierdan por la forma en la que se filtran los eventos.

**Prompt 51.** Comprueba que los mensajes de recuperación de Registry, OpenWeather y las estaciones tienen el color correcto y no se contabilizan como errores activos.

**Prompt 52.** Amplía las posiciones del mapa para mostrar WS-17, WS-18, WS-19 y WS-20 sin que sus marcadores se solapen con los existentes.

## 5. Scripts y despliegue automatizado

**Prompt 53.** Quiero que `lab.sh` compruebe las conexiones con Central, Registry, API_Central y Kafka antes de arrancar los componentes del laboratorio. Si algo falla, debe indicar el motivo.

**Prompt 54.** Revisa que el script descargue los certificados públicos de AWS y compruebe su huella SHA-256 antes de utilizarlos, sin necesitar una clave SSH en los ordenadores del laboratorio.

**Prompt 55.** Comprueba que el script permite guardar el token meteorológico y la API key de OpenWeather sin mostrarlos por pantalla ni incluirlos en GitHub.

**Prompt 56.** Quiero que, si ejecuto dos veces `./deploy/lab.sh pc1 up`, no se creen contenedores duplicados. Los que ya están funcionando deben seguir igual.

**Prompt 57.** Al ejecutar `attach` sobre un contenedor, el menú no aparece hasta que pulsamos Enter. Revisa el problema y corrígelo para que se muestre directamente al conectarnos.

**Prompt 58.** Mejora las descripciones de los menús de FO, Monitor, Engine y WM_W. Quiero que cada opción explique claramente para qué sirve, sin modificar los comandos que ya existen.

**Prompt 59.** Comprueba que podemos salir de un menú con Ctrl-P Ctrl-Q sin detener el contenedor. También quiero poder volver a conectarme después con `attach`.

**Prompt 60.** El profesor puede pedirnos 7 operarios y 5 estaciones en el momento de la corrección. Amplía el script para permitir indicar esas cantidades mediante parámetros sin modificar código.

**Prompt 61.** Comprueba que el script genera automáticamente los identificadores FO-01 a FO-20 y WS-01 a WS-20, y que no se repite ninguno.

**Prompt 62.** Para cada nueva estación WS, el script debe arrancar un Monitor y un Engine con el puerto correspondiente. Comprueba que no hay conflictos de puertos.

**Prompt 63.** Quiero poder pasar de 2 a 7 estaciones sin reiniciar las dos que ya estaban funcionando. El script debe crear únicamente las que faltan.

**Prompt 64.** Comprueba que podemos detener, iniciar y reiniciar un componente concreto desde el script, por ejemplo, el Engine de WS-03, sin afectar a las demás estaciones.

**Prompt 65.** Revisa que las credenciales y el estado del Engine se conserven después de detener o recrear un contenedor. No quiero que se pierdan al hacer un nuevo despliegue.

**Prompt 66.** Con 20 estaciones no tiene sentido abrir automáticamente 40 terminales. Modifica la opción `terminals` para poder elegir qué componentes queremos visualizar.

## 6. Pruebas automáticas y corrección de errores

**Prompt 67.** Ejecuta las pruebas de Release 2 con un Kafka real, pero utiliza un entorno aislado para que los mensajes de prueba no interfieran con los componentes que ya tengo funcionando.

**Prompt 68.** Algunas pruebas de `test_watering_flow.py` fallan de forma intermitente. Investiga si existe una condición de carrera y corrige el problema sin limitarte a repetirlas hasta que pasen.

**Prompt 69.** Prepara una prueba de integración que despliegue 20 FO y 20 WS con Docker real, compruebe su autenticación y ejecute riegos simultáneos. Mide también el consumo de recursos y verifica que no se crean contenedores duplicados.

**Prompt 70.** Después de las correcciones, ejecuta la regresión completa y comprueba que no se han modificado los contenedores, las credenciales ni los datos existentes. Indícame qué pruebas han pasado y cuáles siguen pendientes.
