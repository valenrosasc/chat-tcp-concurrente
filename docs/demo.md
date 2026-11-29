# Demo de sustentación

1. César abre el servidor y explica `bind`, `listen` y la cola del kernel. El backlog tiene conexiones pendientes de aceptación. El límite de la aplicación cuenta conexiones que ya fueron aceptadas y tienen sesión.
2. Valentina abre dos ventanas en la sala `general`. Una envía un mensaje y las dos lo reciben. Cambia una ventana a `soporte` y muestra que los mensajes de `general` quedan en su sala.
3. César corre `python -m unittest tests.test_chat.ChatTests.test_concurrent_clients tests.test_chat.ChatTests.test_slow_writer_does_not_block_room -v`. En la primera prueba, 32 clientes se reparten en 4 salas y se verifican 256 entregas. La segunda detiene la escritura de un solo cliente y verifica que el otro sigue recibiendo.
4. Valentina devuelve las dos ventanas a `general`, cierra una y muestra el aviso de salida en la otra. Apaga el servidor con Ctrl+C, muestra la desconexión y lo vuelve a iniciar en el mismo puerto.

Prueba adicional si queda tiempo: `python -m tests.socket_demo`. Usa un cliente TCP que deja de leer y otro que verifica sus propios mensajes. El número de mensajes hasta saturar el receptor cambia con los búferes del equipo.

## Si el profe pregunta

- **¿Por qué asyncio?** El trabajo principal es esperar mensajes y enviar por red. Cuando una sesión espera una lectura o escritura, el event loop le da turno a otras sesiones.
- **¿Dónde está el estado compartido?** En `_users` y `_rooms` de `ChatServer`. Allí se guardan los usuarios conectados y a quién pertenece cada sala.
- **¿Cómo controlan las carreras?** Validamos y actualizamos esas estructuras en el mismo hilo y el mismo bucle, con operaciones cortas sin `await` en medio.
- **¿Cómo saben dónde termina un mensaje?** Separamos los objetos JSON con un salto de línea. El servidor acumula hasta el delimitador y corta si se supera el máximo de bytes.
- **¿Qué pasa con un cliente lento?** La difusión se limita a agregar un mensaje a su cola. Su escritor espera a que el transporte pueda continuar. Si la cola se llena o la escritura vence, cerramos esa sesión y los demás siguen.
- **¿El backlog y la cola de mensajes son lo mismo?** El backlog pertenece al socket de escucha y contiene conexiones pendientes. La cola de mensajes pertenece a cada cliente aceptado y contiene datos por enviar. Cada una tiene su propio límite.
- **¿Qué hace `drain`?** Cuando el transporte acumula demasiados bytes pendientes, permite esperar espacio sin ocupar el hilo. En nuestro diseño la espera está dentro del escritor del cliente correspondiente.
- **¿Qué demostró la prueba del cliente lento?** En una conexión TCP local detuvimos de manera controlada su operación de escritura. Vimos que la cola se llenó, el lento se desconectó y el rápido recibió todos sus mensajes.
- **¿Cómo liberan recursos?** Quitamos al usuario de la sala y cancelamos las tareas de su sesión. Cerramos el socket y esperamos su cierre con límite de tiempo. Al detener el servidor también cerramos el socket de escucha.
