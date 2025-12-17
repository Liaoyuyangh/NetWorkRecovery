# -*- coding: utf-8 -*-
import os
import json
import asyncio
from datetime import datetime
import redis.asyncio as aioredis
from langchain_openai import ChatOpenAI
from langchain.schema import HumanMessage
from dotenv import load_dotenv

load_dotenv()

# -------------------- 全局配置 --------------------
REDIS_URL = "redis://47.93.185.151:16379/0"
ANALYSIS_STREAM_KEY = "network_analysis_results"
SCRIPT_CHANNEL = "remediation_scripts"  # 发布修复脚本的频道
REM_HIST_KEY = "remediation_history"   # 存储历史修复脚本
STREAM_READ_COUNT = 10

# 大模型配置（用于生成修复脚本）
PLATFORM = os.getenv("ACTIVE_PLATFORM")
MODEL_CONFIG = {
    "model": os.getenv(f"{PLATFORM}_MODEL1"),
    "base_url": os.getenv(f"{PLATFORM}_BASE_URL"),
    "api_key": os.getenv(f"{PLATFORM}_API_KEY"),
    "top_p": 0,
    "temperature": 0.2
}

# -------------------- 全局状态 --------------------
is_running = True
processed_windows = set()  # 避免重复处理

# -------------------- 初始化 --------------------
r = aioredis.from_url(
    REDIS_URL,
    decode_responses=True,
    encoding="utf-8",
    socket_keepalive=True
)

chat_model = ChatOpenAI(
    model=MODEL_CONFIG["model"],
    base_url=MODEL_CONFIG["base_url"],
    api_key=MODEL_CONFIG["api_key"],
    top_p=MODEL_CONFIG["top_p"],
    temperature=MODEL_CONFIG["temperature"],
    timeout=30,
    max_retries=2
)

# -------------------- 工具函数 --------------------
def handle_exit(signum, frame):
    global is_running
    print("\n📤 接收到退出信号，正在优雅关闭...")
    is_running = False


async def generate_remediation_script_with_llm(solutions: list):
    """
    调用大模型生成 Mininet/Ryu 修复脚本
    """
    if not solutions:
        return ""

    prompt_text = f"""
    你是网络运维助手，请根据方案生成**直接操作现有 Mininet/Ryu 网络**的可执行命令行（非重建拓扑）。
    已知方案列表：
    {json.dumps(solutions, ensure_ascii=False, indent=2)}
    已知SDN的网络拓扑：
    h1 h1-eth0:s1-eth1
    h2 h2-eth0:s2-eth1
    s1 lo:  s1-eth1:h1-eth0 s1-eth2:s2-eth2
    s2 lo:  s2-eth1:h2-eth0 s2-eth2:s1-eth2
    c0
    （h为hosts，s为Switch，c为Controller）
    严格遵守以下要求：
    ### 环境约束
1. 所有操作需加 `sudo`（OVS/Mininet 仅 root 可访问）；
2. Mininet 为伪命名空间（无 ip netns），操作交换机/主机需用 `sudo mnexec -a <设备PID> <命令>`（PID 从 `ps aux | grep mininet:<设备名>` 获取）；
3. Mininet 版本无 `mn --attach` 参数，禁用该指令；
4. 执行 `ovs-ofctl` 必须加 `-O OpenFlow13` 指定协议版本。

### 格式规范
【必须】
- 指令首字符为 `sudo`；
- ovs-ofctl 指令带 `-O OpenFlow13`；
- 操作 Mininet 设备（s1/h1等）用 `sudo mnexec -a <PID> <命令>`；
- 仅输出纯可执行单行指令，无多余字符。

【禁止】
- 命令前加 `sh`/`bash`/`python3` 等解释器；
- 生成 Mininet CLI 交互式指令（如 `h1 ping h2`）；
- 使用 `ip netns exec <设备名> <命令>`；
- 省略 `sudo` 或 `-O OpenFlow13`；
- 包含注释、换行、markdown 格式。

### 指令示例
1. 端口操作：sudo ovs-ofctl -O OpenFlow13 mod-port s1 s1-eth2 up
2. 带宽限流：sudo mnexec -a 3932 tc qdisc add dev s1-eth1 root handle 1: htb
3. 流表添加：sudo ovs-ofctl -O OpenFlow13 add-flow s1 priority=100,in_port=1,actions=output:2
4. 命名空间操作：sudo mnexec -a 3932 ip link show
    """

    try:
        response = await chat_model.agenerate([[HumanMessage(content=prompt_text)]])
        # 最新版本读取 content
        script_content = response.generations[0][0].message.content
        return script_content
    except Exception as e:
        print(f"❌ 调用大模型生成脚本失败: {e}")
        return ""


async def handle_analysis_event(payload_json: dict):
    window_key = payload_json.get("window_key")
    analysis = payload_json.get("analysis_conclusion", {})

    if not window_key or window_key in processed_windows:
        return
    processed_windows.add(window_key)

    has_problem = analysis.get("has_problem", False)

    if not has_problem:
        print(f"✅ 窗口 {window_key} 无问题，无需生成修复脚本")
        return

    solutions = analysis.get("solutions", [])
    if not solutions:
        print(f"⚠️ 窗口 {window_key} 有问题，但未提供解决方案")
        return

    print(f"\n🛠 窗口 {window_key} 存在问题，开始生成修复脚本...")
    script_content = await generate_remediation_script_with_llm(solutions)

    if not script_content:
        print(f"⚠️ 窗口 {window_key} 生成脚本失败")
        return

    # 发布到 Redis 频道
    await r.publish(SCRIPT_CHANNEL, script_content)

    # 保存到 Redis Hash，方便查看
    await r.hset(REM_HIST_KEY, window_key, script_content)

    print(f"📤 修复脚本已发布到 Redis 频道 '{SCRIPT_CHANNEL}'")
    print(f"💾 脚本已保存到 Redis Hash '{REM_HIST_KEY}' 下字段 '{window_key}'")
    print("📄 脚本内容预览：\n", script_content[:500], "...\n")
    print(f"✅ 窗口 {window_key} 修复流程结束\n")


# -------------------- 主逻辑 --------------------
async def subscribe_analysis_stream():
    last_id = "0-0"
    print(f"📡 监听分析结果流 {ANALYSIS_STREAM_KEY} ...")

    while is_running:
        try:
            items = await r.xread({ANALYSIS_STREAM_KEY: last_id}, count=STREAM_READ_COUNT, block=1000)
            if not items:
                await asyncio.sleep(1)
                continue

            for stream_name, messages in items:
                for msg_id, msg_data in messages:
                    payload_str = msg_data.get("payload")
                    if not payload_str:
                        continue
                    try:
                        payload_json = json.loads(payload_str)
                        await handle_analysis_event(payload_json)
                        last_id = msg_id
                    except Exception as e:
                        print(f"❌ 解析分析结果失败: {e}")
        except Exception as e:
            print(f"❌ 读取分析结果流失败: {e}")
            await asyncio.sleep(2)


async def main():
    global is_running
    import signal
    signal.signal(signal.SIGINT, handle_exit)
    signal.signal(signal.SIGTERM, handle_exit)

    try:
        await r.ping()
        print("✅ Redis连接成功")
    except Exception as e:
        print(f"❌ Redis连接失败: {e}")
        return

    await subscribe_analysis_stream()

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
