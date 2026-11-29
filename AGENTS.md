# Contexto del repo

- Proyecto Final 2A de IS294. César Villegas y Valentina Rosas. Alcance: chat concurrente TCP por salas con asyncio y GUI Tkinter. Sustentación el lunes 30 de noviembre de 2026 a las 7:30 a. m. (Bogotá).
- Lee README.md para el contrato del protocolo y docs/bitacora-ia.md para las decisiones auditables. Abre los archivos de la tarea, no todo el historial.
- Servidor en chat_tcp/server.py. Protocolo en chat_tcp/protocol.py. GUI en chat_tcp/client.py. Pruebas en tests/test_chat.py. Python 3.10+ y biblioteca estándar.
- Invariantes: mutaciones de usuarios/salas sin await en el mismo event loop. Una cola acotada por cliente. Difusión sin esperar al escritor. Límite de 4096 bytes y cierre con espera acotada.
- Al cambiar un mensaje revisa servidor, GUI, pruebas y README. Ejecuta `python -m unittest discover -v`.
- Para delegar, da un archivo o tarea concreta, contrato, criterio de verificación y reporte corto. Registra prompts relevantes y resultados reales. La revisión humana de la bitácora la escriben sus autores.
