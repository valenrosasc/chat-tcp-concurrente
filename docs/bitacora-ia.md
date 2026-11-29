# Bitácora de asistencia y auditoría

## 27 de noviembre de 2026

Alcance acordado: Proyecto Final 2A, chat concurrente TCP por salas. Se eligió asyncio para una carga dominada por E/S de red y una interfaz local con Tkinter.

| Solicitud o instrucción real (extracto) | Hallazgo o riesgo revisado | Decisión aplicada | Evidencia reproducible |
|---|---|---|---|
| Usuario: «metamosle» y «buen promt engenering y context engenering» con el chat de referencia y la rúbrica previa. | En `process_messages()` de la referencia, una sola tarea atiende la cola global y espera `drain()`. Si ese envío se demora, la tarea queda ocupada y los envíos siguientes esperan. | Se conservó la idea de mensajes JSON por línea. La implementación propia usa una cola acotada y un escritor separado por conexión. Una escritura lenta afecta su propia sesión. | `test_slow_writer_does_not_block_room` y `test_stalled_writer_timeout`. Archivo `chat_tcp/server.py`, métodos `_broadcast`, `_enqueue` y `_send_messages`. |
| Asistente al agente: «Use minimal readable code, proper UI close. No push.» y «Protocol over TCP UTF-8 JSON object per LF; max 4096 bytes INCLUDING LF.» | El cliente inicialmente duplicaba el formato JSON y su límite. Los límites podrían quedar diferentes con un cambio posterior. | Se reutilizó `encode_message` y `decode_message` del protocolo. La GUI acumula fragmentos y las operaciones de red quedan en un hilo separado. | `chat_tcp/protocol.py`, `chat_tcp/client.py` y prueba `test_partial_and_combined_frames`. |
| Asistente al agente: «Keep Tk UI thread responsive; background I/O, bounded queues if applicable; safely handle reconnect, close, EOF and short timeouts.» | La GUI liberaba su referencia al hilo de red apenas se pulsaba Desconectar. Una reconexión inmediata podía solaparse con el cierre anterior. | Se espera la salida del hilo anterior antes de habilitar otra conexión. Las colas de interfaz y red tienen límites. | `chat_tcp/client.py`, métodos `disconnect` y `poll`. Demostración de desconexión y reconexión de dos ventanas. |

Hallazgo adicional de revisión: los cambios de sala y nombres pueden quedar inconsistentes si una operación se suspende a la mitad. La implementación mantiene validación, actualización y publicación en tramos síncronos dentro del mismo bucle. Se comprueba con `test_room_isolation_and_room_change` y `test_name_uniqueness_and_reuse_after_eof`.

Verificación asistida en Windows con Python 3.10: 10 pruebas pasaron. La prueba de carga comprobó 256 entregas con 32 clientes en cuatro salas. Un ensayo con dos instancias Tkinter comprobó mensajes, cambio de sala, reconexión y apagado. En el ensayo con un socket que dejó de leer, el cliente rápido recibió 264 ecos y el servidor retiró al lento. El número depende del sistema.

## Auditoría para completar por César y Valentina

Cada integrante debe ejecutar sus pruebas, revisar una decisión y dejar su propia corrección o verificación. Anoten la fecha, el prompt exacto si lo usaron, qué observaron antes, qué línea revisaron o corrigieron, el comando ejecutado y el resultado. Los hallazgos de arriba son de la revisión asistida. La intervención humana se registra cuando suceda, con evidencia comprobable.

- César: recorrer `_broadcast`, `_enqueue` y `_send_messages`. Correr las pruebas de cliente lento y explicar por qué el estado compartido se actualiza sin `await`.
- Valentina: comprobar el cambio de sala y el cierre de una conexión. Correr las pruebas del delimitador y apagado, y verificar que el puerto vuelve a abrirse.
