import os
import json
import asyncio
from datetime import datetime, timedelta
import redis.asyncio as aioredis
from langchain_openai import ChatOpenAI
from collections import defaultdict
from dotenv import load_dotenv
import signal
from redis.exceptions import ResponseError
from jinja2 import Environment, FileSystemLoader
load_dotenv()

# -------------------- 全局配置 --------------------
# 初始化 Jinja2 环境
template_env = Environment(
    loader=FileSystemLoader("prompts"),  # 模板目录
    autoescape=False,
    trim_blocks=True,
    lstrip_blocks=True
)
REDIS_URL = "redis://47.93.185.151:16379/0"
# 改为监听两个独立频道
NLP_PUBSUB_CHANNELS = {
    "host": "host_nlp_descriptions",
    "interface": "interface_nlp_descriptions",
    "traffic": "traffic_nlp_descriptions"
}
NLP_STORE_KEY = "nlp_descriptions_store"
# 为每个类别单独设置分析结果Stream
ANALYSIS_STREAM_KEYS = {
    "host": "host_network_analysis_results",
    "interface": "interface_network_analysis_results",
    "traffic": "traffic_network_analysis_results"
}
STREAM_MAXLEN = 1000

# 聚合配置（每个类别独立生效）
AGGREGATION_WINDOW_SEC = 20
AGGREGATION_MIN_MSG_COUNT = 1
BUFFER_DELAY = 2  # 延迟等待最后指标到达，单位秒

# 按类别拆分预期指标（可根据实际情况调整）
TOTAL_EXPECTED_METRICS = {
    "host": [
        "mininet_host_cpu_util",
        "mininet_host_mem_total",
        "mininet_host_mem_usage",
        "mininet_host_disk_usage",
        "mininet_host_process_count",
    ],
    "interface": [
        "mininet_rx_bytes",
        "mininet_tx_bytes",
        "mininet_rx_rate_bytes",
        "mininet_tx_rate_bytes",
    ],
    "traffic": [
        "mininet_traffic_bandwidth",  # 新增traffic基础指标
        "mininet_traffic_jitter",
        "mininet_traffic_loss_rate"
    ]
}

# 大模型配置
PLATFORM = os.getenv("ACTIVE_PLATFORM")
ANALYSIS_MODEL = {
    "model": os.getenv(f"{PLATFORM}_MODEL1"),
    "base_url": os.getenv(f"{PLATFORM}_BASE_URL"),
    "api_key": os.getenv(f"{PLATFORM}_API_KEY"),
    "top_p": 0,
    "temperature": 0.1
}

# -------------------- 全局状态（按类别拆分） --------------------
is_running = True
# 聚合缓存：类别 → window_key → 指标 → 实体 → NLP数据
aggregation_cache = defaultdict(lambda: defaultdict(lambda: defaultdict(dict)))
# 每个类别-窗口的首次聚合时间
window_first_aggregate_time = defaultdict(dict)
# 每个类别已执行的窗口
window_executed = defaultdict(set)
window_lock = asyncio.Lock()

# -------------------- Redis & Chat Model 初始化 --------------------
r = aioredis.from_url(
    REDIS_URL,
    decode_responses=True,
    encoding="utf-8",
    socket_keepalive=True
)

chat_model = ChatOpenAI(
    model=ANALYSIS_MODEL["model"],
    base_url=ANALYSIS_MODEL["base_url"],
    api_key=ANALYSIS_MODEL["api_key"],
    top_p=ANALYSIS_MODEL["top_p"],
    temperature=ANALYSIS_MODEL["temperature"],
    timeout=50,
    max_retries=2
)


# -------------------- 工具函数 --------------------
def get_window_key(timestamp: str) -> str:
    try:
        dt = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        window_dt = dt - timedelta(
            seconds=dt.second % AGGREGATION_WINDOW_SEC,
            microseconds=dt.microsecond
        )
        return window_dt.strftime("%Y-%m-%d_%H:%M:%S")
    except Exception as e:
        print(f"❌ 生成窗口标识失败 | 时间戳：{timestamp} | 错误：{e}")
        current_dt = datetime.now()
        window_dt = current_dt - timedelta(
            seconds=current_dt.second % AGGREGATION_WINDOW_SEC,
            microseconds=current_dt.microsecond
        )
        return window_dt.strftime("%Y-%m-%d_%H:%M:%S")


# -------------------- 聚合函数（按类别聚合） --------------------
async def aggregate_nlp_data(pubsub_msg: str, category: str):
    """按类别聚合NLP数据"""
    try:
        payload = json.loads(pubsub_msg)
        metric = payload.get("metric")
        entities = payload.get("entity_list", [])
        nlp_description = payload.get("nlp_description", "")
        timestamp = payload.get("timestamp", datetime.utcnow().isoformat() + "Z")

        if not all([metric, nlp_description]):
            print(f"⚠️ {category} 聚合失败 | 字段缺失：{payload}")
            return

        window_key = get_window_key(timestamp)

        async with window_lock:
            # 记录该类别-窗口的首次聚合时间
            if window_key not in window_first_aggregate_time[category]:
                window_first_aggregate_time[category][window_key] = datetime.now()

            entity_key = ",".join(entities)
            # 按类别存入缓存
            aggregation_cache[category][window_key][metric][entity_key] = {
                "entities": entities,
                "nlp_description": nlp_description,
                "timestamp": timestamp
            }

        print(f"📊 {category} 聚合数据 - 窗口:{window_key} | 指标:{metric} | 实体:{entities}")

    except Exception as e:
        print(f"❌ {category} 聚合NLP数据失败：{e}")
        import traceback
        traceback.print_exc()


# -------------------- 窗口周期检查器（按类别检查） --------------------
async def periodic_window_checker():
    while is_running:
        await asyncio.sleep(1)
        now = datetime.now()
        async with window_lock:
            # 遍历每个类别
            for category in NLP_PUBSUB_CHANNELS.keys():
                # 遍历该类别下的所有窗口
                for window_key in list(aggregation_cache[category].keys()):
                    first_time = window_first_aggregate_time[category].get(window_key)
                    if not first_time:
                        continue

                    window_data = aggregation_cache[category][window_key]
                    current_metrics = set(window_data.keys())
                    expected_metrics = TOTAL_EXPECTED_METRICS[category]

                    # 条件1：该类别所有预期指标到齐，立即分析
                    if set(expected_metrics).issubset(current_metrics):
                        if window_key not in window_executed[category]:
                            window_executed[category].add(window_key)
                            # 异步分析该类别-窗口数据
                            asyncio.create_task(analyze_window_data(window_key, category))
                            continue

                    # 条件2：窗口超时 + 延迟缓冲，强制分析
                    elapsed = (now - first_time).total_seconds()
                    if elapsed >= AGGREGATION_WINDOW_SEC + BUFFER_DELAY:
                        if window_key not in window_executed[category]:
                            window_executed[category].add(window_key)
                            asyncio.create_task(analyze_window_data(window_key, category))


# -------------------- 窗口分析（按类别独立分析） --------------------
async def analyze_window_data(window_key: str, category: str):
    try:
        async with window_lock:
            if window_key not in aggregation_cache[category]:
                window_executed[category].discard(window_key)
                window_first_aggregate_time[category].pop(window_key, None)
                return
            window_data = aggregation_cache[category][window_key].copy()

        # 统计该类别的覆盖指标
        covered_metrics = set(window_data.keys())
        total_msg_count = sum(len(entities_data) for entities_data in window_data.values())
        covered_metrics_count = len(covered_metrics)
        total_expected_count = len(TOTAL_EXPECTED_METRICS[category])
        coverage_rate = round((covered_metrics_count / total_expected_count) * 100, 2) if total_expected_count else 0

        # 消息数不足则跳过
        if total_msg_count < AGGREGATION_MIN_MSG_COUNT:
            print(f"⏰ {category} 窗口{window_key}消息数不足（{total_msg_count}/{AGGREGATION_MIN_MSG_COUNT}），跳过")
            async with window_lock:
                aggregation_cache[category].pop(window_key, None)
                window_executed[category].discard(window_key)
                window_first_aggregate_time[category].pop(window_key, None)
            return

        # 构造该类别的结构化数据
        structured_data = []
        for metric, entities_data in window_data.items():
            for entity_key, data in entities_data.items():
                structured_data.append({
                    "指标类别": category,
                    "具体指标": metric,
                    "涉及实体": data["entities"],
                    "监控时间": data["timestamp"],
                    "监控数据描述": data["nlp_description"]
                })

        # 调用大模型分析该类别数据（无需拉取Ryu事件）
        analysis_result = await analyze_category_network(
            structured_data, window_key, category,
            covered_metrics, covered_metrics_count,
            total_expected_count, coverage_rate
        )

        # 结果存入对应类别的Stream
        result_event = {
            "window_key": window_key,
            "category": category,
            "analysis_conclusion": analysis_result
        }
        await r.xadd(
            ANALYSIS_STREAM_KEYS[category],
            {"payload": json.dumps(result_event, ensure_ascii=False, indent=2)},
            maxlen=STREAM_MAXLEN
        )

        # 清理缓存
        async with window_lock:
            aggregation_cache[category].pop(window_key, None)
            window_executed[category].discard(window_key)
            window_first_aggregate_time[category].pop(window_key, None)

        print("\n" + "=" * 100)
        print(f"【{category} 分析结果 - 窗口:{window_key}】")
        print(f"核心结论：{json.dumps(analysis_result, ensure_ascii=False, indent=2)}")
        print("=" * 100 + "\n")

    except Exception as e:
        print(f"❌ {category} 分析窗口{window_key}失败：{e}")
        import traceback
        traceback.print_exc()
        async with window_lock:
            window_executed[category].discard(window_key)
            window_first_aggregate_time[category].pop(window_key, None)


# -------------------- 类别专属网络分析（移除Ryu事件） --------------------
async def analyze_category_network(
        structured_data: list, window_key: str, category: str,
        covered_metrics: set, covered_metrics_count: int,
        total_expected_count: int, coverage_rate: float
):



    covered_metrics_list = list(covered_metrics)

    # 构造渲染参数（包含所有模板中需要的变量）
    render_params = {
        "category": category,
        "window_key": window_key,
        "window_end": datetime.strptime(window_key, "%Y-%m-%d_%H:%M:%S") + timedelta(seconds=AGGREGATION_WINDOW_SEC),
        "covered_metrics_count": covered_metrics_count,
        "total_expected_count": total_expected_count,
        "coverage_rate": coverage_rate,
        "covered_metrics_list": covered_metrics_list,
        "structured_data": json.dumps(structured_data, ensure_ascii=False, indent=2)
    }
    try:
        template = template_env.get_template(f"{category}_prompt.j2")
        prompt = template.render(**render_params)
    except Exception as e:
        print(f"⚠️ 加载Jinja2模板失败：{e}")

    # 构造类别专属Prompt
#     prompt = f"""
# 你是资深网络运维专家，需基于以下{category}类别的监控指标NLP描述，进行专属分析：
#
# ### 分析范围
# 时间窗口：{window_key} 至 {datetime.strptime(window_key, "%Y-%m-%d_%H:%M:%S") + timedelta(seconds=AGGREGATION_WINDOW_SEC)}
# {category}类别覆盖指标总数（去重后）：{covered_metrics_count}
# {category}类别预期总指标数：{total_expected_count}
# 指标覆盖率：{coverage_rate}%
# 涵盖指标列表：{covered_metrics_list}
#
# ### {category}类别全量监控指标数据
# {json.dumps(structured_data, ensure_ascii=False, indent=2)}
#
# ### 分析要求
# 1. 聚焦{category}类别：仅分析该类别下的指标状态，不跨类别关联；
# 2. 问题描述：若有问题，说明类型、影响范围、核心原因；若无问题，明确说明"{category}类别网络运行正常，无专属问题"；
# 3. 解决方案：若有问题，给出针对{category}类别的可落地解决方案；若无问题则为空；
# 4. 输出格式（严格JSON，无额外内容，必须包含以下字段）：
# {{
#   "has_problem": true/false,
#   "category": "{category}",
#   "covered_metrics_count": {covered_metrics_count},
#   "total_expected_metrics_count": {total_expected_count},
#   "coverage_rate": {coverage_rate},
#   "covered_metrics_list": {covered_metrics_list},
#   "problem_summary": "问题总结",
#   "problem_detail": "问题详细描述",
#   "solutions": ["解决方案1", "解决方案2"]
# }}
#     """
    # 保存Prompt到文件（按类别区分）
    safe_window_key = window_key.replace(":", "-")
    prompt_file_path = f"{category}_prompts_window_{safe_window_key}.txt"
    try:
        with open(prompt_file_path, "w", encoding="utf-8") as f:
            f.write(prompt)
        print(f"💾 已保存{category}类别提示词到文件：{prompt_file_path}")
    except Exception as e:
        print(f"❌ {category} 保存提示词失败：{e}")

    # 调用大模型
    try:
        response = await chat_model.ainvoke(prompt)
        analysis_result = json.loads(response.content.strip())

        # 标准化字段
        analysis_result["has_problem"] = bool(analysis_result.get("has_problem", False))
        analysis_result["category"] = category
        analysis_result["covered_metrics_count"] = covered_metrics_count
        analysis_result["total_expected_metrics_count"] = total_expected_count
        analysis_result["coverage_rate"] = coverage_rate
        analysis_result["covered_metrics_list"] = covered_metrics_list
        analysis_result["solutions"] = list(analysis_result.get("solutions") or [])
        if not analysis_result["has_problem"]:
            analysis_result["problem_summary"] = f"{category}类别网络运行正常，无专属问题"
            analysis_result["problem_detail"] = ""
        return analysis_result

    except asyncio.TimeoutError:
        print(f"❌ {category} 分析超时 - 窗口:{window_key}")
        return {
            "has_problem": None,
            "category": category,
            "covered_metrics_count": covered_metrics_count,
            "total_expected_metrics_count": total_expected_count,
            "coverage_rate": coverage_rate,
            "covered_metrics_list": covered_metrics_list,
            "problem_summary": f"{category}类别分析超时",
            "problem_detail": "大模型调用超时，无法完成分析",
            "solutions": []
        }
    except json.JSONDecodeError:
        print(f"❌ {category} 大模型输出格式错误 - 窗口:{window_key} | 输出：{response.content[:300]}")
        return {
            "has_problem": None,
            "category": category,
            "covered_metrics_count": covered_metrics_count,
            "total_expected_metrics_count": total_expected_count,
            "coverage_rate": coverage_rate,
            "covered_metrics_list": covered_metrics_list,
            "problem_summary": f"{category}类别分析结果格式错误",
            "problem_detail": f"大模型输出非JSON格式：{response.content[:300]}",
            "solutions": []
        }
    except Exception as e:
        print(f"❌ {category} 分析失败 - 窗口:{window_key}：{e}")
        import traceback
        traceback.print_exc()
        return {
            "has_problem": None,
            "category": category,
            "covered_metrics_count": covered_metrics_count,
            "total_expected_metrics_count": total_expected_count,
            "coverage_rate": coverage_rate,
            "covered_metrics_list": covered_metrics_list,
            "problem_summary": f"{category}类别分析失败",
            "problem_detail": str(e),
            "solutions": []
        }


# -------------------- Redis Pub/Sub 多频道订阅 --------------------
async def subscribe_nlp_pubsub():
    pubsub = r.pubsub()
    # 订阅所有类别对应的频道
    for channel in NLP_PUBSUB_CHANNELS.values():
        await pubsub.subscribe(channel)

    print(f"✅ 已订阅 Pub/Sub 频道：{list(NLP_PUBSUB_CHANNELS.values())}")
    print(f"💾 可从Redis Hash {NLP_STORE_KEY} 读取NLP历史数据（30分钟内）")
    print(
        f"📋 聚合配置：窗口{AGGREGATION_WINDOW_SEC}秒 | 最小消息数{AGGREGATION_MIN_MSG_COUNT} | 延迟缓冲{BUFFER_DELAY}秒")
    print("📡 正在监听NLP描述消息...（按Ctrl+C退出）\n")

    try:
        while is_running:
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1)
            if msg:
                channel = msg["channel"]
                pubsub_data = msg["data"]
                # 识别消息所属类别
                category = next((cat for cat, chan in NLP_PUBSUB_CHANNELS.items() if chan == channel), None)
                if not category:
                    print(f"⚠️ 未知频道消息：{channel}，跳过")
                    continue

                print("\n" + "-" * 80)
                print(f"📨 接收到{category}类别NLP消息 | 频道：{channel}")
                print(f"消息内容：{json.dumps(json.loads(pubsub_data), ensure_ascii=False, indent=2)}")
                print("-" * 80 + "\n")
                # 异步聚合该类别数据
                asyncio.create_task(aggregate_nlp_data(pubsub_data, category))
    except Exception as e:
        print(f"❌ Pub/Sub 订阅失败：{e}")
        import traceback
        traceback.print_exc()
    finally:
        # 取消所有订阅
        for channel in NLP_PUBSUB_CHANNELS.values():
            await pubsub.unsubscribe(channel)
        await pubsub.close()


# -------------------- 信号处理 --------------------
def handle_exit(signum, frame):
    global is_running
    print("\n📤 接收到退出信号，正在优雅关闭...")
    is_running = False


# -------------------- 主函数 --------------------
async def main():
    global is_running
    is_running = True

    signal.signal(signal.SIGINT, handle_exit)
    signal.signal(signal.SIGTERM, handle_exit)

    try:
        await r.ping()
        print("✅ Redis连接成功")
    except Exception as e:
        print(f"❌ Redis连接失败：{e}")
        return

    if not all([ANALYSIS_MODEL["model"], ANALYSIS_MODEL["base_url"], ANALYSIS_MODEL["api_key"]]):
        print("❌ 大模型配置缺失，请检查.env文件")
        return

    # 并行运行多频道订阅和周期检查器
    await asyncio.gather(
        subscribe_nlp_pubsub(),
        periodic_window_checker()
    )

    print("\n🔌 正在关闭资源...")
    await r.close()
    print("✅ 资源已关闭，程序退出")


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