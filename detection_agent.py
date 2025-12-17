import os
import json
import asyncio
import signal
from datetime import datetime, timedelta
import redis.asyncio as aioredis
from langchain_openai import ChatOpenAI
from collections import defaultdict
from dotenv import load_dotenv
import concurrent.futures

load_dotenv()

# -------------------- 全局配置 --------------------
REDIS_URL = "redis://47.93.185.151:16379/0"

# 为不同类别创建独立的NLP发布频道
NLP_PUBSUB_CHANNELS = {
    "host": "host_nlp_descriptions",
    "interface": "interface_nlp_descriptions",
    "traffic": "traffic_nlp_descriptions"
}

# 只保留host和interface的订阅频道
CHANNELS = {
    "host": "metrics_update:host",
    "interface": "metrics_update:interface",
    "traffic": "metrics_update:traffic"
}

AGGREGATION_WINDOW = 3
MAX_WORKERS = 5

# -------------------- 初始化 --------------------
r = aioredis.from_url(
    REDIS_URL,
    decode_responses=True,
    encoding="utf-8",
    socket_keepalive=True
)

platform = os.getenv("DETECT_PLATFORM")
chat_model = ChatOpenAI(
    model=os.getenv(f"{platform}_MODEL1"),
    base_url=os.getenv(f"{platform}_BASE_URL"),
    api_key=os.getenv(f"{platform}_API_KEY"),
    top_p=0,
    temperature=0,
    timeout=30,
    max_retries=1
)

# 只保留host和interface的模型配置
chat_models = {
    "host": chat_model,
    "interface": chat_model,
    "traffic": chat_model
}

# -------------------- 全局缓存与控制 --------------------
metric_entity_cache = defaultdict(lambda: defaultdict(dict))
metric_lock = defaultdict(lambda: defaultdict(asyncio.Lock))
metric_timer_running = defaultdict(lambda: defaultdict(bool))
is_running = True
# 新增：traffic触发信号（当host/interface有消息时置为True）
trigger_traffic = asyncio.Event()
# traffic专属缓存/锁（不变）
traffic_cache = defaultdict(lambda: defaultdict(list))
traffic_lock = asyncio.Lock()

# -------------------- 工具函数 --------------------
def summarize_entity_metric(values):
    try:
        numeric_vals = [float(v[1]) for v in values if v[1] and v[1].replace('.', '').isdigit()]
        if not numeric_vals:
            return None
        return sum(numeric_vals) / len(numeric_vals)
    except Exception as e:
        print(f"⚠️ 计算平均值失败：{e}")
        return None


async def generate_metric_nlp_async(chat_model, category, metric, aggregated_data):
    try:
        prompt = f"""
你是专业的网络运维分析师，请分析以下{category}类别下{metric}指标的所有实体聚合数据，并生成自然语言描述：

### 1. 指标概况
- 类别：{category}
- 指标名：{metric}
- 涉及实体数量：{len(aggregated_data['entity_list'])}
- 涉及实体：{', '.join(aggregated_data['entity_list'])}

### 2. 各实体核心统计（全量数据）
{json.dumps(aggregated_data['entity_stats'], ensure_ascii=False, indent=2, default=str)}

### 3. 指标完整时间序列（同一时间点包含所有实体取值）
说明：每个时间点(ts)下，values表示各实体在该时刻的指标值

{json.dumps(aggregated_data['timeline'], ensure_ascii=False, indent=2, default=str)}

### 分析要求：
1. 整体视角：总结该指标下所有实体的共性特征（如整体趋势、数值范围、稳定性）；
2. 个体差异：对比不同实体的数值差异、波动情况；
3. 输出格式：仅输出自然语言描述，无需额外格式和说明，语言简洁专业。
        """

        try:
            response = await asyncio.wait_for(chat_model.ainvoke(prompt), timeout=20)
        except AttributeError:
            loop = asyncio.get_running_loop()
            response = await loop.run_in_executor(None, lambda: chat_model.invoke(prompt))

        nlp_desc = response.content.strip()
        print(f"【大模型输出 - {category}.{metric}】: {nlp_desc}\n")
        return nlp_desc

    except asyncio.TimeoutError:
        print(f"❌ 大模型调用超时 - {category}.{metric}")
        return f"{category}.{metric}指标分析超时，涉及实体：{aggregated_data['entity_list']}"

    except Exception as e:
        print(f"❌ 生成NLP失败 - {category}.{metric}：{e}")
        import traceback
        traceback.print_exc()
        return f"{category}.{metric}指标分析失败：{str(e)}"


# -------------------- 核心聚合逻辑 --------------------
async def aggregate_metric_after_window(category, metric):
    try:
        await asyncio.sleep(AGGREGATION_WINDOW)
        print(f"\n⏰ [{category}.{metric}] 聚合窗口期结束，开始聚合所有实体")

        async with metric_lock[category][metric]:
            entity_data_cache = metric_entity_cache[category][metric].copy()
            if not entity_data_cache:
                print(f"[{category}.{metric}] 窗口期内无有效数据，跳过")
                metric_timer_running[category][metric] = False
                return

            aggregated_data = {
                "entity_list": list(entity_data_cache.keys()),
                "entity_stats": {},
                "entity_timeseries_raw": {},
                "timeline": []
            }

            for entity, timeseries_data in entity_data_cache.items():
                avg_val = summarize_entity_metric(timeseries_data)
                try:
                    numeric_vals = [float(v[1]) for v in timeseries_data if v[1] and v[1].replace('.', '').isdigit()]
                except:
                    numeric_vals = []

                aggregated_data["entity_stats"][entity] = {
                    "数据点总数": len(timeseries_data),
                    "平均值": round(avg_val, 2) if avg_val else None,
                    "最小值": min(numeric_vals) if numeric_vals else None,
                    "最大值": max(numeric_vals) if numeric_vals else None,
                    "数值波动范围": f"{min(numeric_vals)} - {max(numeric_vals)}" if numeric_vals else None
                }
                aggregated_data["entity_timeseries_raw"][entity] = timeseries_data

            aggregated_data["timeline"] = merge_timeseries_by_timestamp(
                aggregated_data["entity_timeseries_raw"]
            )

            # 调用大模型生成NLP
            nlp_desc = await generate_metric_nlp_by_chunks(chat_models[category], category, metric, aggregated_data)

            # 核心改动：根据category发布到对应的专属频道
            publish_channel = NLP_PUBSUB_CHANNELS.get(category)
            if not publish_channel:
                print(f"⚠️ [{category}.{metric}] 无对应的发布频道，跳过发布")
                metric_entity_cache[category][metric].clear()
                metric_timer_running[category][metric] = False
                return

            publish_data = {
                "timestamp": (datetime.utcnow() + timedelta(hours=8)).isoformat() + "Z",
                "category": category,
                "metric": metric,
                "entity_count": len(aggregated_data['entity_list']),
                "entity_list": aggregated_data['entity_list'],
                "nlp_description": nlp_desc
            }

            # 发布到对应类别的专属频道
            await r.publish(publish_channel, json.dumps(publish_data, ensure_ascii=False))
            print(
                f"✅ [{category}.{metric}] 已发布NLP描述到Pub/Sub频道 {publish_channel} → 实体数：{len(aggregated_data['entity_list'])}")

            # 清空缓存和标记
            metric_entity_cache[category][metric].clear()
            metric_timer_running[category][metric] = False

    except Exception as e:
        print(f"❌ 聚合任务失败 - {category}.{metric}：{e}")
        import traceback
        traceback.print_exc()
        async with metric_lock[category][metric]:
            metric_timer_running[category][metric] = False
            metric_entity_cache[category][metric].clear()


async def handle_message(category, metric, entity):
    try:
        key = f"metrics:{category}:{metric}:{entity}"
        try:
            raw = await asyncio.wait_for(r.get(key), timeout=5)
        except asyncio.TimeoutError:
            print(f"⚠️ 读取Redis超时 - {key}")
            return
        except Exception as e:
            print(f"⚠️ 读取Redis失败 - {key}：{e}")
            return

        if not raw:
            print(f"⚠️ [{category}.{metric}.{entity}] 无Redis数据，跳过")
            return

        try:
            timeseries_data = json.loads(raw)
        except:
            print(f"⚠️ 解析时序数据失败 - {key}")
            return

        print(f"\n📥 【Redis读取数据 - {category}.{metric}.{entity}】")
        print(f"Key: {key} | 数据条数：{len(timeseries_data)}")

        async with metric_lock[category][metric]:
            metric_entity_cache[category][metric][entity] = timeseries_data
            current_count = len(metric_entity_cache[category][metric])
            print(f"📊 [{category}.{metric}] 已缓存实体{entity} → 当前缓存实体数：{current_count}")

            if not metric_timer_running[category][metric]:
                metric_timer_running[category][metric] = True
                print(f"⏳ [{category}.{metric}] 启动{AGGREGATION_WINDOW}秒聚合窗口期")
                asyncio.create_task(aggregate_metric_after_window(category, metric))
            # 核心新增：当host/interface有消息时，触发traffic信号
        if category in ["host", "interface"]:
            trigger_traffic.set()  # 置为True，通知traffic可以执行

    except Exception as e:
        print(f"❌ 处理消息失败 - {category}.{metric}.{entity}：{e}")
        import traceback
        traceback.print_exc()


ENTITY_CHUNK_SIZE = 5  # 每块实体数量，可根据实际情况调整


async def generate_metric_nlp_by_chunks(chat_model, category, metric, aggregated_data):
    entity_list = aggregated_data['entity_list']
    chunks = [entity_list[i:i + ENTITY_CHUNK_SIZE] for i in range(0, len(entity_list), ENTITY_CHUNK_SIZE)]
    all_nlp_desc = []

    for idx, chunk in enumerate(chunks, 1):
        # 只保留当前 chunk 的数据
        chunk_data = {
            "entity_list": chunk,
            "entity_stats": {e: aggregated_data['entity_stats'][e] for e in chunk},
            "timeline": [
                {
                    "ts": ts_point["ts"],
                    "values": {e: ts_point["values"][e] for e in chunk if e in ts_point["values"]}
                } for ts_point in aggregated_data['timeline']
            ]
        }

        # 调用原来的 generate_metric_nlp_async
        print(f"\n💡 正在处理 chunk {idx}/{len(chunks)}: 实体 {chunk}")
        chunk_desc = await generate_metric_nlp_async(chat_model, category, metric, chunk_data)
        all_nlp_desc.append(chunk_desc)

    final_desc = "\n\n".join(all_nlp_desc)
    return final_desc


# -------------------- 信号处理 & 主函数 --------------------
def handle_exit(signum, frame):
    global is_running
    print("\n📤 接收到退出信号，正在优雅关闭...")
    is_running = False


# -------------------- Traffic专属逻辑（被动触发） --------------------
async def traffic_worker():
    """traffic工作协程：等待host/interface触发信号，再读取List并聚合"""
    while is_running:
        # 等待触发信号（host/interface有消息时被激活）
        await trigger_traffic.wait()
        print("\n🔔 收到host/interface触发信号，开始处理traffic指标")

        try:
            # 1. 读取Redis List中的traffic数据
            await read_traffic_from_redis()

            # 2. 聚合traffic数据并生成NLP
            async with traffic_lock:
                if not traffic_cache:
                    print("⚠️ traffic缓存无数据，跳过聚合")
                    trigger_traffic.clear()  # 重置信号
                    continue

                # 构造aggregated_data（适配原有大模型格式）
                aggregated_data = {
                    "entity_list": list(traffic_cache.keys()),
                    "entity_stats": {},
                    "timeline": []
                }

                # 遍历每个端到端实体（如h3>h2）
                for entity, metric_data in traffic_cache.items():
                    traffic_datas = metric_data["traffic"]
                    if not traffic_datas:
                        continue

                    # 计算统计值
                    bandwidth_list = [d["bandwidth"] for d in traffic_datas]
                    jitter_list = [d["jitter"] for d in traffic_datas]
                    loss_rate_list = [d["loss_rate"] for d in traffic_datas]

                    aggregated_data["entity_stats"][entity] = {
                        "数据点总数": len(traffic_datas),
                        "带宽平均值": round(sum(bandwidth_list) / len(bandwidth_list), 2) if bandwidth_list else None,
                        "抖动平均值": round(sum(jitter_list) / len(jitter_list), 3) if jitter_list else None,
                        "丢包率平均值": round(sum(loss_rate_list) / len(loss_rate_list), 2) if loss_rate_list else None,
                        "带宽波动范围": f"{min(bandwidth_list)} - {max(bandwidth_list)}" if bandwidth_list else None
                    }

                    # 构造时间线
                    for data in traffic_datas:
                        aggregated_data["timeline"].append({
                            "ts": data["ts"],
                            "values": {entity: {
                                "bandwidth": data["bandwidth"],
                                "jitter": data["jitter"],
                                "loss_rate": data["loss_rate"]
                            }}
                        })

                # 3. 调用大模型生成NLP（复用chunk逻辑）
                nlp_desc = await generate_metric_nlp_by_chunks(
                    chat_models["traffic"],
                    "traffic",
                    "traffic",
                    aggregated_data
                )

                # 4. 发布到traffic专属频道
                publish_channel = NLP_PUBSUB_CHANNELS["traffic"]
                publish_data = {
                    "timestamp": (datetime.utcnow() + timedelta(hours=8)).isoformat() + "Z",
                    "category": "traffic",
                    "metric": "traffic",
                    "entity_count": len(aggregated_data['entity_list']),
                    "entity_list": aggregated_data['entity_list'],
                    "nlp_description": nlp_desc
                }
                await r.publish(publish_channel, json.dumps(publish_data, ensure_ascii=False))
                print(f"✅ [traffic] 已发布NLP到频道 {publish_channel} → 实体数：{len(aggregated_data['entity_list'])}")

                # 5. 清空缓存
                traffic_cache.clear()

        except Exception as e:
            print(f"❌ traffic处理失败：{e}")
            import traceback
            traceback.print_exc()
        finally:
            # 重置触发信号，等待下一次host/interface消息
            trigger_traffic.clear()


# -------------------- Traffic数据读取函数（不变） --------------------
async def read_traffic_from_redis():
    """读取Redis List中的traffic数据（如metrics:udp:h3>h2）"""
    try:
        TRAFFIC_REDIS_LIST_PREFIX = "metrics:udp"
        # 1. 获取所有traffic相关的Redis List Key
        traffic_list_keys = await r.keys(f"{TRAFFIC_REDIS_LIST_PREFIX}:*")
        if not traffic_list_keys:
            print("⚠️ 未找到traffic相关的Redis List")
            return

        # 2. 遍历每个List Key
        for list_key in traffic_list_keys:
            entity = list_key.split(":")[-1]  # 提取h3>h2等实体
            metric = "traffic"

            # 3. 读取List所有数据
            list_data = await r.lrange(list_key, 0, -1)
            if not list_data:
                continue

            # 4. 解析并存入缓存
            for item in list_data:
                try:
                    data = json.loads(item)
                    traffic_data = {
                        "ts": data["timestamp"],
                        "bandwidth": data["bandwidth_mbps"],
                        "jitter": data["jitter_ms"],
                        "loss_rate": data["loss_rate"]
                    }
                    async with traffic_lock:
                        traffic_cache[entity][metric].append(traffic_data)
                except Exception as e:
                    print(f"⚠️ 解析traffic数据失败（{list_key}）：{e}")
                    continue

            print(f"📥 读取traffic数据 | 实体：{entity} | 数据条数：{len(list_data)}")
    except Exception as e:
        print(f"❌ 读取traffic数据失败：{e}")
        import traceback
        traceback.print_exc()
async def main():
    global is_running
    is_running = True

    signal.signal(signal.SIGINT, handle_exit)
    signal.signal(signal.SIGTERM, handle_exit)

    executor = concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS)
    loop = asyncio.get_running_loop()
    loop.set_default_executor(executor)

    pubsub = r.pubsub()
    retry_count = 0
    max_retry = 3
    while retry_count < max_retry and is_running:
        try:
            await pubsub.subscribe(*CHANNELS.values())
            print(f"✅ 已启动 | 聚合窗口期：{AGGREGATION_WINDOW}秒 | 订阅频道：{CHANNELS}")
            print(f"📡 NLP描述发布配置：{NLP_PUBSUB_CHANNELS}")
            print("📡 正在监听Pub/Sub消息...（按Ctrl+C退出）")
            break
        except Exception as e:
            retry_count += 1
            print(f"❌ 订阅失败（重试{retry_count}/{max_retry}）：{e}")
            await asyncio.sleep(2)
    else:
        print("❌ 订阅失败次数过多，退出")
        return

    # 核心新增：启动traffic工作协程（被动触发）
    asyncio.create_task(traffic_worker())
    heartbeat_interval = 30
    last_heartbeat = datetime.now()
    try:
        while is_running:
            try:
                msg = await asyncio.wait_for(pubsub.get_message(ignore_subscribe_messages=True), timeout=1)
                if msg:
                    channel = msg["channel"]
                    raw_data = msg["data"]

                    print("\n" + "-" * 80)
                    print(f"📨 【接收到消息】")
                    print(f"频道：{channel}")
                    print(f"原始数据：{json.dumps(json.loads(raw_data), ensure_ascii=False, indent=2)}")
                    print("-" * 80 + "\n")

                    try:
                        category = next(cat for cat, chan in CHANNELS.items() if chan == channel)
                        data = json.loads(raw_data)
                        metric = data.get("metric")
                        # 根据不同类别获取对应的实体名称
                        if category == "host":
                            entity = data.get("host")
                        elif category == "interface":
                            entity = data.get("iface")
                        else:
                            entity = None

                        if not metric or not entity:
                            print(f"⚠️ 消息字段缺失：metric={metric}, entity={entity}")
                            continue
                    except (StopIteration, ValueError, json.JSONDecodeError) as e:
                        print(f"⚠️ 解析消息失败：{e}")
                        continue

                    asyncio.create_task(handle_message(category, metric, entity))

                if (datetime.now() - last_heartbeat).total_seconds() > heartbeat_interval:
                    await r.ping()
                    last_heartbeat = datetime.now()

            except asyncio.TimeoutError:
                continue
            except Exception as e:
                print(f"❌ 监听消息失败：{e}")
                try:
                    await pubsub.resubscribe()
                except:
                    pass
                await asyncio.sleep(1)

    finally:
        print("\n🔌 正在关闭资源...")
        await pubsub.close()
        await r.close()
        executor.shutdown(wait=True)
        print("✅ 资源已关闭，程序退出")


def merge_timeseries_by_timestamp(entity_timeseries: dict):
    """
    {
      entity1: [[ts, v], [ts, v]],
      entity2: [[ts, v], [ts, v]]
    }
    =>
    [
      { "ts": ts, "values": { entity1: v1, entity2: v2 } }
    ]
    """
    timeline = defaultdict(dict)

    for entity, series in entity_timeseries.items():
        for ts, val in series:
            timeline[ts][entity] = val

    return [
        {"ts": ts, "values": values}
        for ts, values in sorted(timeline.items())
    ]


if __name__ == "__main__":
    if os.name == "nt":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n✅ 用户手动退出")
    except Exception as e:
        print(f"\n❌ 程序崩溃：{e}")
        import traceback

        traceback.print_exc()