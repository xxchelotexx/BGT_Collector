import asyncio
import json
import re
import os
import time
import sys
from datetime import datetime, timezone
import threading
from collections import defaultdict
import nest_asyncio
from pymongo import MongoClient
from dotenv import load_dotenv
from curl_cffi import requests

# CONFIGURACIÓN DE CONSOLA PARA EMOTICONES
if sys.stdout.encoding != 'utf-8':
    sys.stdout.reconfigure(encoding='utf-8')

# Cargar variables de entorno
load_dotenv()

# Aplicar nest_asyncio
nest_asyncio.apply()

# --- CONFIGURACIÓN MONGODB ATLAS ---
db_user = os.getenv("MONGO_USER")
db_pass = os.getenv("MONGO_PASS")
db_cluster = os.getenv("MONGO_CLUSTER")

MONGO_URI = f"mongodb+srv://{db_user}:{db_pass}@{db_cluster}/?retryWrites=true&w=majority"

try:
    client = MongoClient(MONGO_URI)
    db = client["Monitor_P2P_Bolivia"]
    collection = db["BGT_PRICE"]
    client.admin.command('ping')
    print("✅ Conexión a MongoDB establecida.")

except Exception as e:
    print(f"❌ Error de conexión a MongoDB: {e}")
    exit(1)


# --- URLs DEFINIDAS ---
URL_COMPRAS = "https://www.bitget.com/p2p-trade/sell?paymethodIds=-1&fiatName=BOB"
URL_VENTAS = "https://www.bitget.com/p2p-trade?paymethodIds=-1&fiatName=BOB"


# --- FUNCIONES AUXILIARES ---
def clean_number(text):
    if not text:
        return 0.0

    text = text.upper().replace("BOB", "").replace("USDT", "").replace("≈", "").replace(",", "").strip()
    match = re.findall(r"[0-9\.]+", text)

    if not match:
        return 0.0

    try:
        return float(match[0])
    except:
        return 0.0


def extract_limits(text):
    if not text:
        return 0.0, 0.0

    parts = text.replace(",", "").replace("BOB", "").replace("–", "-").split("-")

    try:
        val_min = float(re.findall(r"[0-9\.]+", parts[0])[0])
        val_max = float(re.findall(r"[0-9\.]+", parts[1])[0]) if len(parts) > 1 else val_min
        return val_min, val_max
    except:
        return 0.0, 0.0


# --- SCRAPING BITGET P2P ---
async def scrape_bitget_p2p(url_unused: str, operation_type: str):

    api_url = "https://www.bitget.com/v1/p2p/pub/adv/queryAdvList"

    all_results = []
    prefix = f"[{operation_type.upper()}]"

    side_value = 1 if operation_type == "compras_usdt" else 2

    headers = {
        "accept": "application/json, text/plain, */*",
        "content-type": "application/json",
        "origin": "https://www.bitget.com",
        "referer": "https://www.bitget.com/es/p2p-trade/buy/USDT?fiatCode=BOB",
        "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
    }

    payload = {
        "adAreaId": 0,
        "allowPlaceOrderFlag": "1",
        "attentionMerchantFlag": False,
        "coinCode": "USDT",
        "fiatCode": "BOB",
        "languageType": 7,
        "orderBy": 1,
        "pageNo": 1,
        "pageSize": 50,
        "rookieFriendlyFlag": False,
        "side": side_value
    }

    hay_mas_datos = True

    try:

        while hay_mas_datos:

            print(f"📄 {prefix} Consultando API página {payload['pageNo']}...")

            response = requests.post(
                api_url,
                json=payload,
                headers=headers,
                impersonate="chrome110",
                timeout=30
            )

            # VALIDAR RESPUESTA HTTP
            if response.status_code != 200:
                print(f"❌ {prefix} Error HTTP {response.status_code}.")
                return None

            # VALIDAR JSON
            try:
                res_json = response.json()
            except Exception as e:
                print(f"❌ {prefix} Error al interpretar JSON: {e}")
                return None

            # VALIDAR RESPUESTA DE LA API
            if not isinstance(res_json, dict):
                print(f"❌ {prefix} Respuesta inválida de la API.")
                return None

            # VALIDAR CÓDIGO DE NEGOCIO DE LA API
            if res_json.get("code") not in (None, 0, "0", "00000"):
                print(f"❌ {prefix} Error API: {res_json.get('code')} - {res_json.get('msg', '')}")
                return None

            data = res_json.get('data', {})

            if not isinstance(data, dict):
                print(f"❌ {prefix} Estructura de datos inválida.")
                return None

            anuncios_api = data.get('dataList', [])
            #print(anuncios_api)

            # VALIDAR ANUNCIOS
            if not anuncios_api:
                if payload['pageNo'] == 1:
                    print(f"❌ {prefix} La API no devolvió anuncios.")
                    return None

                break

            for adv in anuncios_api:

                all_results.append({
                    "tipo": operation_type,
                    "merchant": str(adv.get('nickName', 'N/A')),
                    "precio_bob": float(adv.get('price', 0.0)),
                    "monto_usdt": float(adv.get('lastAmount', 0.0)),
                    "limit_min": float(adv.get('minAmount', 0.0)),
                    "limit_max": float(adv.get('maxAmount', 0.0)),

                    "raw_merchant": {
                        "nickName": str(adv.get('nickName', 'N/A')),
                        "price": str(adv.get('price', '0')),
                        "tradableQuantity": str(adv.get('lastAmount', '0')),
                        "minSingleTransAmount": str(adv.get('minAmount', '0')),
                        "maxSingleTransAmount": str(adv.get('maxAmount', '0'))
                    }
                })

            hay_mas_datos = data.get('hasNextPage', False)

            if hay_mas_datos and payload['pageNo'] < 10:
                payload['pageNo'] += 1
                time.sleep(0.5)
            else:
                hay_mas_datos = False

        if not all_results:
            print(f"❌ {prefix} No se obtuvieron registros.")
            return None

        print(f"📈 {prefix} Total capturado: {len(all_results)} registros.")

        return all_results

    except Exception as e:
        print(f"❌ Error en scraping API {operation_type}: {e}")
        return None


# --- PROCESAMIENTO DE DATOS ---
# def procesar_datos_db(data, trade_type):

#     agrupado = defaultdict(
#         lambda: {
#             "suma": 0.0,
#             "conteo": 0,
#             "min": float('inf'),
#             "max": 0.0,
#             "inmediato": 0.0
#         }
#     )

#     vol_total = 0.0

#     for item in data:

#         precio = item.get("precio_bob")
#         cantidad_usdt = item.get("monto_usdt")
#         l_min = item.get("limit_min")
#         l_max = item.get("limit_max")

#         if not precio or not cantidad_usdt:
#             continue

#         if (l_max / precio) >= cantidad_usdt:
#             l_max_final = cantidad_usdt * precio
#         else:
#             l_max_final = l_max

#         vol_total += cantidad_usdt

#         agrupado[precio]["suma"] += cantidad_usdt
#         agrupado[precio]["conteo"] += 1

#         if l_min < agrupado[precio]["min"]:
#             agrupado[precio]["min"] = l_min

#         if l_max_final > agrupado[precio]["max"]:
#             agrupado[precio]["max"] = l_max_final

#         agrupado[precio]["inmediato"] += l_max_final / precio

#     datos_finales = {}

#     for k, v in agrupado.items():

#         price_key = f"{k:.2f}".replace(".", "_")

#         datos_finales[price_key] = {
#             "suma": v["suma"],
#             "conteo": v["conteo"],
#             "min": v["min"] if v["min"] != float('inf') else 0.0,
#             "max": v["max"],
#             "inmediato": v["inmediato"]
#         }

#     return {
#         "trade_type": trade_type,
#         "vol_total": vol_total,
#         "datos_agrupados": datos_finales
#     }
def procesar_datos_db(data, trade_type):
  agrupado = defaultdict(lambda: {
      "suma": 0.0,
      "conteo": 0,
      "min": float("inf"),
      "max": 0.0,
      "inmediato": 0.0,
  })

  vol_total = 0.0

  for item in data:
    precio = item.get("precio_bob")
    cantidad_usdt = item.get("monto_usdt", 0.0)
    l_min = item.get("limit_min", 0.0)
    l_max = item.get("limit_max", 0.0)

    # Solo descartamos si no hay precio válido
    if not precio or precio <= 0:
      continue

    if cantidad_usdt > 0 and (l_max / precio) >= cantidad_usdt:
      l_max_final = cantidad_usdt * precio
    else:
      l_max_final = l_max

    vol_total += cantidad_usdt

    agrupado[precio]["suma"] += cantidad_usdt
    agrupado[precio]["conteo"] += 1

    if l_min < agrupado[precio]["min"]:
      agrupado[precio]["min"] = l_min

    if l_max_final > agrupado[precio]["max"]:
      agrupado[precio]["max"] = l_max_final

    agrupado[precio]["inmediato"] += l_max_final / precio

  datos_finales = {}

  for k, v in agrupado.items():
    price_key = f"{k:.2f}".replace(".", "_")

    datos_finales[price_key] = {
        "suma": v["suma"],
        "conteo": v["conteo"],
        "min": v["min"] if v["min"] != float("inf") else 0.0,
        "max": v["max"],
        "inmediato": v["inmediato"],
    }

  return {
      "trade_type": trade_type,
      "vol_total": vol_total,
      "datos_agrupados": datos_finales,
  }


# --- EJECUCIÓN ASÍNCRONA ---
async def main_async():

    compras_task = scrape_bitget_p2p(URL_VENTAS, "compras_usdt")
    ventas_task = scrape_bitget_p2p(URL_COMPRAS, "ventas_usdt")

    results = await asyncio.gather(compras_task, ventas_task)

    return results[0], results[1]


# --- OBTENER Y GUARDAR DATOS ---
def obtener_y_guardar_datos():

    print(f"\n--- 🕒 CICLO DE SCRAPING: {datetime.now().strftime('%H:%M:%S')} ---")

    start_time = time.time()

    try:

        data_compras, data_ventas = asyncio.run(main_async())

        # VALIDAR QUE AMBAS CONSULTAS SEAN EXITOSAS
        if data_compras is None or data_ventas is None:

            print("❌ ERROR: Falló la consulta de compras o ventas.")
            print("⚠️ No se guardará ningún registro en MongoDB.")

            return

        # VALIDAR QUE AMBAS CONSULTAS TENGAN DATOS
        if not data_compras or not data_ventas:

            print("❌ ERROR: Una de las consultas no devolvió datos.")
            print("⚠️ No se guardará ningún registro en MongoDB.")

            return

        # PROCESAMIENTO
        resultado_compras = procesar_datos_db(data_compras, "BUY")
        resultado_ventas = procesar_datos_db(data_ventas, "SELL")

        # VALIDAR QUE EL PROCESAMIENTO HAYA GENERADO DATOS
        if not resultado_compras["datos_agrupados"] or not resultado_ventas["datos_agrupados"]:
            print("❌ ERROR: El procesamiento generó resultados vacíos.")
            print("⚠️ No se guardará ningún registro en MongoDB.")
            return

        # EXTRACCIÓN DE MERCHANTS
        merchant_buy = [item["raw_merchant"] for item in data_compras]
        merchant_sell = [item["raw_merchant"] for item in data_ventas]

        documento = {
            "timestamp": datetime.now(timezone.utc),
            "exchange": "bitget",
            "resultados": [resultado_compras, resultado_ventas],
            "merchant_buy": merchant_buy,
            "merchant_sell": merchant_sell
        }

        # INSERTAR SOLAMENTE SI TODO FUE EXITOSO
        collection.insert_one(documento)

        duration = time.time() - start_time

        print(f"⏱️ Tiempo de ejecución: {duration:.2f} segundos")

        print(
            f"✅ ÉXITO: {len(data_compras) + len(data_ventas)} "
            f"anuncios guardados en MongoDB."
        )

    except Exception as e:

        print(f"❌ Error fatal en proceso principal: {e}")
        print("⚠️ No se guardará ningún registro en MongoDB.")


# --- WORKER ---
def worker():

    while True:

        obtener_y_guardar_datos()

        print("⏳ Esperando 10 segundos para la siguiente ronda...")

        time.sleep(10)


# --- EJECUCIÓN PRINCIPAL ---
if __name__ == '__main__':

    print("🚀 Recolector Bitget P2P -> MongoDB iniciado.")

    t = threading.Thread(target=worker, daemon=True)
    t.start()

    try:
        while True:
            time.sleep(1)

    except KeyboardInterrupt:
        print("\n🛑 Deteniendo recolector Bitget...")
