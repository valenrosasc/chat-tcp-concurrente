# Chat TCP concurrente por salas

Proyecto Final 2, opción A · Arquitectura Cliente-Servidor (IS294).
César David Villegas Naranjo y Valentina Rosas Coral.

## Ejecutar

Requiere Python 3.10 o posterior con Tkinter para la interfaz. El servidor y las pruebas usan la biblioteca estándar.

1. Desde la raíz del repo, inicia el servidor con `python -m chat_tcp.server`.
2. En dos terminales adicionales ejecuta `python -m chat_tcp.client`.
3. Conecta con dos nombres distintos y la misma sala. Envía un mensaje. Cambia de sala desde una ventana y vuelve a enviar para demostrar el aislamiento.
4. Cierra el servidor con Ctrl+C y observa cómo se desconectan los clientes.

El servidor escucha en `127.0.0.1:9090` de forma predeterminada. Para dos equipos de una red privada, indica en `--host` la IPv4 de la interfaz del servidor y usa esa misma dirección en los clientes. El tráfico del ejercicio usa TCP en texto claro.

## Arquitectura y concurrencia

| Parte | Qué hace |
|---|---|
| Socket de escucha | Crea un socket TCP IPv4, hace `bind` y `listen`. El kernel mantiene la cola de conexiones pendientes y `asyncio` gestiona la aceptación. |
| Sesión | Cada conexión tiene sus propias tareas de lectura y escritura. Mientras una espera E/S, el bucle sigue ejecutando otras sesiones. |
| Estado de salas | El mismo bucle posee el mapa de nombres y las salas. Los cambios de nombre/sala y el envío a colas son operaciones síncronas cortas. Se completan sin ceder el control a otra corrutina. |
| Salida | Cada cliente tiene su cola acotada. Difundir un mensaje agrega una copia lógica a cada cola con `put_nowait`. Cada escritor hace su propio `drain`. Se retira al cliente si su cola se llena o si su escritura excede el tiempo de espera. |
| Cierre | Se deja de aceptar conexiones, se paran las sesiones, se retiran de su sala y se cierran los sockets. `wait_closed` tiene un límite para evitar un cierre indefinido. |

Configuración predeterminada: hasta 64 clientes, backlog de 64, 32 mensajes pendientes por cliente, 10 s para presentarse, 300 s sin recibir una trama completa y 2 s para escritura o espera de cierre. La aplicación usa `SO_REUSEADDR` en POSIX y enlace exclusivo con `SO_EXCLUSIVEADDRUSE` en Windows. La prueba de reinicio verifica que se puede volver a abrir el puerto después del cierre.

## Protocolo

Una línea UTF-8 por mensaje. Cada línea contiene un objeto JSON y termina en `\n`. Máximo de 4096 bytes incluida la terminación. TCP puede dividir una línea entre varias lecturas o entregar varias juntas. El lector conserva los fragmentos hasta encontrar el delimitador.

| Solicitud del cliente | Respuesta observable |
|---|---|
| `{"type":"join","name":"Ana","room":"general"}` | `joined` con nombre y sala. El primer mensaje debe ser `join`. Otro `join` con el mismo nombre permite cambiar de sala. |
| `{"type":"chat","text":"Hola"}` | `chat` con nombre, sala y texto para los miembros de esa sala, incluido el remitente. |
| `{"type":"quit"}` | Cierra la conexión. |

Los demás miembros reciben `presence` con `action` (`joined` o `left`), nombre y sala. Una petición inválida recibe `error` con `code` y `message`. Si es el ingreso inicial, el servidor cierra después del error. Una trama que supera el límite o una conexión por encima de la capacidad se cierra. Los nombres activos son únicos y se comparan sin distinguir mayúsculas.

## Carga y sustentación

```powershell
python -m unittest discover -v
python -m unittest tests.test_chat.ChatTests.test_concurrent_clients tests.test_chat.ChatTests.test_slow_writer_does_not_block_room -v
```

- Carga local reproducible con 32 clientes TCP, cuatro salas y 256 entregas comprobadas. Cada cliente recibe los ocho mensajes de su sala.
- La prueba del cliente lento detiene de forma controlada la escritura de una sola conexión. El cliente rápido sigue recibiendo y el servidor retira al lento cuando se llena su cola. Así se reproduce la condición aunque el búfer TCP local sea grande.
- `python -m tests.socket_demo` prueba un socket que deja de leer de verdad. El número de mensajes hasta la saturación depende de los búferes del sistema.
- En la defensa, expliquen dónde se define el límite de conexiones, por qué TCP necesita un delimitador y qué ocurre cuando un escritor deja de avanzar.

La [bitácora](docs/bitacora-ia.md) registra la asistencia de IA y deja las verificaciones del equipo por completar con evidencia propia. [Demo y preguntas para ensayar](docs/demo.md).

Referencia de diseño: [Azuronis/Asyncio-TCP-Chat](https://github.com/Azuronis/Asyncio-TCP-Chat/tree/10d660da8bf4319cd3960812687cb62f31e609df).
