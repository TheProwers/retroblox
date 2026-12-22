# RetroBlox en Render + Neon

Un solo servicio de Render sirve el juego, las cuentas/tienda y el tiempo real. Neon guarda cuentas, llaves y compras.

## Puesta en marcha (≈10 minutos)

1. **Neon** (neon.com): crea un proyecto y copia la *connection string* (empieza por `postgresql://`).
   No hace falta crear tablas: el servidor las crea solo la primera vez.
2. **GitHub**: sube esta carpeta a un repositorio nuevo (con `public/index.html` dentro).
3. **Render** (render.com): *New → Blueprint* (o *Web Service*), elige el repositorio y el plan **Free**.
   Variables de entorno:
   - `DATABASE_URL` = la cadena de Neon
   - `JWT_SECRET` = una clave larga al azar (el Blueprint la genera sola)
4. Cuando termine, abre la URL `https://…onrender.com`: ese es tu juego.

## Cosas que conviene saber

- Si nadie entra durante 15 min, Render duerme el servidor; el primer jugador espera ~1 min. Mientras haya gente jugando no se duerme.
- No añadas tarjeta en Render: así, si te pasas de límites, suspende el servicio en vez de cobrarte.
- Si alojas el HTML en otro sitio, abre `public/index.html`, busca `const RB_SERVER = ''` y pon la URL de Render; y en Render añade `ALLOWED_ORIGIN` con la URL de tu juego.
- Las rondas de Combate FFA viven en memoria (se pierden si el servidor se reinicia, no pasa nada).
- Para probar en tu PC: `npm install` y `DATABASE_URL=… JWT_SECRET=… node server.js` → http://localhost:3000
