import requests
import time
from datetime import datetime, timedelta
import redis
import json

PROM_URL = "http://192.168.192.130:9090/api/v1/query_range"

# -------------------- Redis 配置 --------------------
REDIS_HOST = "47.93.185.151"
REDIS_PORT = 16379
REDIS_DB = 0
REDIS_EXPIRE = 1800  # 30 分钟过期

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB)


# -------------------- 三个固定 Pub/Sub 频道 --------------------
CHANNEL_HOST = "metrics_update:host"
CHANNEL_INTERFACE = "metrics_update:interface"
CHANNEL_SWITCH = "metrics_update:switch"


# -------------------- 指标列表 --------------------
METRICS = [
    # 主机与接口
    "mininet_rx_bytes",
    "mininet_tx_bytes",
    "mininet_rx_rate_bytes",
    "mininet_tx_rate_bytes",
    "mininet_host_cpu_util",
    "mininet_host_mem_total",
    "mininet_host_mem_usage",
    "mininet_host_disk_usage",
    "mininet_host_process_count",

    # 交换机
    "mininet_switch_port_rx_dropped",
    "mininet_switch_port_tx_dropped",
    "mininet_switch_port_rx_errors",
    "mininet_switch_port_tx_errors",
]


# ---------------------------------------------------------
# 查询某个指标的 query_range 数据
# ---------------------------------------------------------
def query_metric(metric, minutes=15):
    end = int(time.time())
    start = end - minutes * 60

    payload = {
        "query": metric,
        "start": start,
        "end": end,
        "step": "15s"
    }

    resp = requests.get(PROM_URL, params=payload)
    data = resp.json()

    results = []

    if "data" in data and "result" in data["data"]:
        for item in data["data"]["result"]:

            labels = item.get("metric", {})
            values = item.get("values", [])

            formatted_values = []
            for v in values:
                ts = int(float(v[0]))
                dt = datetime.utcfromtimestamp(ts) + timedelta(hours=8)
                formatted_values.append([dt.strftime("%Y-%m-%d %H:%M:%S"), v[1]])

            results.append({
                "labels": labels,
                "values": formatted_values
            })

    return results


# ---------------------------------------------------------
# 分类写入 Redis + 发布 Pub/Sub 通知
# ---------------------------------------------------------
def store_results(metric, results):

    for item in results:
        labels = item["labels"]
        values = item["values"]

        # ---- HOST ----
        if "host" in labels:
            host = labels["host"]

            redis_key = f"metrics:host:{metric}:{host}"
            r.set(redis_key, json.dumps(values), ex=REDIS_EXPIRE)

            r.publish(CHANNEL_HOST, json.dumps({
                "metric": metric,
                "host": host
            }))

            print(f"[HOST] {redis_key} updated → notify {CHANNEL_HOST}")

        # ---- INTERFACE ----
        elif "iface" in labels:
            iface = labels["iface"]

            redis_key = f"metrics:interface:{metric}:{iface}"
            r.set(redis_key, json.dumps(values), ex=REDIS_EXPIRE)

            r.publish(CHANNEL_INTERFACE, json.dumps({
                "metric": metric,
                "iface": iface
            }))

            print(f"[INTERFACE] {redis_key} updated → notify {CHANNEL_INTERFACE}")

        # ---- SWITCH ----
        elif "switch" in labels:
            sw = labels["switch"]
            port = labels.get("port")

            if port:
                redis_key = f"metrics:switch:{metric}:{sw}:{port}"
                body = {"metric": metric, "switch": sw, "port": port}
            else:
                redis_key = f"metrics:switch:{metric}:{sw}"
                body = {"metric": metric, "switch": sw}

            r.set(redis_key, json.dumps(values), ex=REDIS_EXPIRE)

            r.publish(CHANNEL_SWITCH, json.dumps(body))

            print(f"[SWITCH] {redis_key} updated → notify {CHANNEL_SWITCH}")

        else:
            print(f"[UNKNOWN] metric={metric} labels={labels}")


# ---------------------------------------------------------
# 主循环：每两分钟采集一次
# ---------------------------------------------------------
if __name__ == "__main__":
    print("=== Collector Started (Loop Every 120s) ===\n")

    while True:
        print("\n--- Collecting metrics ---")

        for metric in METRICS:
            print(f"Querying metric: {metric}")
            results = query_metric(metric)
            store_results(metric, results)

        print("\nFinished this round → sleep 120 seconds...\n")
        time.sleep(1200)
