# XSURF 360 – שרת מולטיפלייר / Multiplayer server

השרת הזה מחבר בין שחקני XSURF בזמן אמת (WebSocket בכתובת `/ws`). המשחק עצמו מתארח ב-Netlify ומתחבר לשרת הזה אוטומטית.
אין בו חבילות חיצוניות – רק Node.js בגרסה 18 ומעלה.

## איך זה מחובר
- השרת רץ ב-Render (שירות Web חינמי, אזור Frankfurt) מהמאגר הזה: https://xsurf-multiplayer.onrender.com
- אחרי שינוי בקוד השרת כאן: ב-Render ← xsurf-multiplayer ← Manual Deploy ← Deploy latest commit.
- המשחק ב-Netlify מכיר את כתובת השרת מראש, כך שאין צורך להקליד כתובת.
- `/health` מחזיר מצב: כמה שחקנים מחוברים וכמה חדרים פתוחים.

## הערות
- בשרת החינמי של Render השרת "נרדם" אחרי 15 דקות בלי שחקנים, והחיבור הראשון אחרי זה לוקח עד דקה. המשחק מציג "מעירים את השרת…" בזמן הזה.
- הדירוג והניצחונות נשמרים ב-`data/players.json`; בשרת החינמי הקובץ מתאפס כשהשרת מופעל מחדש (לשמירה קבועה צריך דיסק בתשלום).
- דיווחים על שחקנים נכתבים ל-`data/reports.log` ומופיעים גם בלוג של השרת (ב-Render: Logs).

## בדיקה על המחשב (בלי אינטרנט)
1. התקינו Node.js (https://nodejs.org – גרסת LTS) ושימו את קובץ המשחק בשם `public/index.html` ליד `server.js`.
2. הריצו `node server.js` ופתחו `http://localhost:8080` (ובטלפון באותה רשת: `http://<IP של המחשב>:8080`).
   כשהמשחק מוגש מהשרת המקומי הוא מתחבר אליו ולא לשרת ב-Render.

## English (short)
`node server.js` (PORT env var, default 8080) runs the real-time socket at `/ws` and `/health` (status, CORS-enabled).
If `public/index.html` exists it is served at `/`; otherwise `/` shows a small status page, or redirects to `GAME_URL` when that env var is set.
The Netlify build of the game connects to this server by default; a `?mp=<server>` link or the address field in MULTIPLAYER overrides it.
