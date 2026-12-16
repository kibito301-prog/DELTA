# Delta Bot · BingX + Telegram (Railway)

Port de "Delta 1m · Entrada y Salida" a Python, con entradas en velas de 3m.

## Puesta en marcha
1. Telegram: crea el bot con @BotFather (token). Escríbele un mensaje y abre
   `https://api.telegram.org/bot<TOKEN>/getUpdates` para ver tu `chat.id`.
2. GitHub: descomprime el ZIP y sube TODOS los archivos a la raíz del repositorio
   (incluidos `.python-version`, `.gitignore` y `.env.example`, que van ocultos).
3. Railway: New Project → Deploy from GitHub repo → pestaña Variables: añade
   `TELEGRAM_BOT_TOKEN` y `TELEGRAM_CHAT_ID`.
4. Recomendado: añade un Volume montado en `/data` para que las señales abiertas
   sobrevivan a los redeploys.
5. En unos segundos llega "Delta Bot arrancado". Usa **una sola réplica**.

Comandos: `/estado` (incluye el resumen del último análisis) `/stats` `/pausa` `/reanudar` `/backtest`

## Todas las monedas de BingX
`SYMBOLS=ALL` (por defecto) vigila todos los perpetuos USDT de BingX (sin TradFi) y
actualiza la lista cada hora (`REFRESCO_MONEDAS_H`). Cada vela cerrada:

1. **Binance** (si responde): 1 petición ligera por moneda. Las velas de BingX solo se piden
   si la moneda tiene delta fuerte y volumen suficiente (condición necesaria de entrada), o si
   tiene posición abierta. Las que no pueden dar señal no cuestan nada más.
2. **WebSocket de BingX** (monedas que no están en Binance, o todas si Binance está bloqueado):
   se reparte en conexiones de `WS_POR_CONEXION` monedas y el delta se mide sin peticiones.
3. Las señales de la misma vela se ordenan por fuerza (|delta| × volumen relativo): con
   `MAX_POSICIONES` se abren primero las mejores. `MAX_SENALES_VELA` limita cuántas se envían
   (0 = todas).

Opcionales: `VOL_MIN_USDT` (volumen 24h mínimo para vigilar una moneda), `MAX_MONEDAS` (tope),
`BINGX_RPS` / `BINANCE_RPS` (peticiones por segundo; si hay HTTP 429 se pausa solo).
La estrategia, los filtros y las salidas son exactamente los mismos.

## Estrategia
| | SHORT (tu indicador) | LONG (espejo, `DIRECCION=both`) |
|---|---|---|
| Zona | techo de 20 velas en las últimas 6 | suelo de 20 velas |
| Delta | ≤ -30% del volumen | ≥ +30% |
| Volumen | ≥ 1.2 × media 20 | igual |
| Gatillo | cierre < mínimo anterior | cierre > máximo anterior |
| Stop | máximo de las últimas 6 velas | mínimo |
| SALIR | delta ≥ +30% y cierre > máximo anterior | al revés |

Añadido (se puede quitar): filtro EMA50 de 15m y stop entre 0.25% y 3%.
La entrada se evalúa al cierre de la vela. El STOP se avisa en cuanto el precio lo cruza
(tu indicador espera al cierre).

## Delta: de dónde sale
- **Binance Futures** (si el servidor tiene acceso): volumen taker oficial de cada vela.
- **BingX WebSocket** (automático si Binance está bloqueado): cada trade se clasifica
  como compra o venta agresiva. No da señal en velas que no haya escuchado enteras:
  tras arrancar hay que esperar a la primera vela completa.
- Las velas de precio, el stop y las órdenes son siempre de BingX.

Binance responde HTTP 451 desde muchas IPs de Railway. Con `DATA_SOURCE=auto` no hay
que hacer nada.

## Órdenes automáticas
Primero en demo: `AUTO_TRADE=true`, `BINGX_DEMO=true`, y las claves de BingX
(permiso de trading de futuros, SIN permiso de retiro).
Para dinero real: `BINGX_DEMO=false`.

- Tamaño: `RIESGO_USDT` es lo que pierdes si salta el stop (sin contar comisiones ni
  deslizamiento), con tope `NOCIONAL_MAX_USDT`.
- El stop se envía junto a la orden; si no se puede poner, la posición se cierra.
- No abre si ya tienes posición en esa moneda.
- `MAX_PERDIDA_DIA_R`: deja de abrir órdenes al perder esas R en el día (UTC).

## Antes de arriesgar dinero
    pip install -r requirements.txt
    python backtest.py --symbols BTCUSDT,ETHUSDT,SOLUSDT --days 30
Compara 1m, 3m y 5m con y sin filtro (usa precios de Binance, no de BingX).
También desde Telegram con `/backtest`. Si la media en R es negativa, no actives órdenes.

Pruebas: `pip install pytest && pytest -q`

Aviso: no es asesoramiento financiero; los futuros con apalancamiento pueden perder rápido.
