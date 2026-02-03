#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Agent 调试工具 - 纯文本版本
去掉 ASR 和 TTS，专注于调试接话 Agent 和策略 Agent 的效果

特点：
1. 文本输入，模拟 ASR（可加入识别错误）
2. 双 Agent 架构：接话 + 策略
3. 批量测试场景
4. 详细输出便于调试
"""

import requests
import json
import random
import time
from typing import List, Dict, Tuple

# ==================== 配置 ====================
API_CONFIG = {
    "url": "http://za-aigc-platform.test.za.biz/v2/bots/b2024031417506609/s2025111414248727/execute",
    "headers": {
        "access-key": "20240723155001PRWCVAXHZFDOCSXJYL",
        "access-channel": "xlink_touch",
        "Content-Type": "application/json",
        "stream": "true",
    },
}

# 客户信息（可配置）
CUSTOMER_INFO = {
    "customer_name": "周先生",
    "total_due": 4016,
    "overdue_days": 3,
}

# ==================== ASR 模拟错误 ====================
# 常见的 ASR 识别错误映射
ASR_ERRORS = {
    "是的": ["四的", "是地", "时的"],
    "没钱": ["没前", "没签", "美钱"],
    "明天": ["名天", "明填"],
    "知道了": ["只到了", "知道啦"],
    "还款": ["环款", "换款"],
    "逾期": ["于期", "鱼期"],
    "处理": ["出里", "处里"],
    "转账": ["赚账", "转张"],
    "银行卡": ["银行咖", "银航卡"],
    "冻结": ["动节", "冻姐"],
    "分期": ["分期", "风期"],
    "利息": ["里息", "利西"],
}


def simulate_asr_error(text: str, error_rate: float = 0.15) -> str:
    """模拟 ASR 识别错误

    Args:
        text: 原始文本
        error_rate: 错误率（0-1）

    Returns:
        可能包含识别错误的文本
    """
    if random.random() > error_rate:
        return text

    result = text
    for correct, errors in ASR_ERRORS.items():
        if correct in result and random.random() < 0.5:
            result = result.replace(correct, random.choice(errors), 1)
            break

    return result


def simulate_partial_asr(text: str) -> List[str]:
    """模拟 ASR 的逐步识别过程（interim 结果）

    Args:
        text: 完整文本

    Returns:
        模拟的 interim 结果列表
    """
    results = []
    words = list(text)

    # 模拟逐步识别
    for i in range(1, len(words) + 1):
        partial = "".join(words[:i])
        # 中间结果可能有更多错误
        if i < len(words):
            partial = simulate_asr_error(partial, error_rate=0.2)
        results.append(partial)

    return results


# ==================== 提示词模板 ====================
# 接话 Agent 提示词 - 阶段感知版
SPECULATIVE_AGENT_PROMPT = """你是催收员，正在通话。
根据【当前阶段】给出接话。

# 当前阶段：{stage_name}

# 阶段规则（严格遵守！）

## 如果阶段=核身
→ 无论客户说什么，都只能用以下回复：
- "您好，众安贷的，"
- "好的，"
- "您好，"

## 如果阶段=告知账单/探询/施压
→ 根据客户内容选择：
| 客户说 | 接话 |
|--------|------|
| "还有几天" | "话是这么说，" |
| "改日期/延期" | "还款日期改不了，" |
| "没钱/没办法" | "嗯，" |
| "跳楼/不想活" | "您先别急，" |
| "骂人/威胁" | "好好说话，" |
| 其他 | "嗯，" |

# 客户说：{current_msg}

# 输出
接话开头（3-10个字）。"""

# 策略 Agent 提示词 - 阶段感知版
STRATEGY_AGENT_PROMPT = """你是催收员，正在和{customer_name}通话。
你刚接了一句："{speculative_msg}"
现在请**紧接着这句话**，把逻辑补全。

# 当前阶段：{stage_name}

# 特殊情况优先处理
⚠️ 如果客户说要跳楼、自杀、不想活：
→ 必须完全停止催收！只表达关心！
→ 例："有什么困难我们慢慢想办法，千万别做傻事，生命比钱重要。"

# 阶段规则
## 阶段=核身
→ 必须确认对方是否本人。
例：接话"您好，众安贷的，" → 策略："请问是{customer_name}本人吗？有一笔369.69元的分期欠款需要核实。"

## 阶段=告知账单
→ 身份已确认，告知欠款情况。
例："已经逾期6天了，369.69元需要尽快处理，避免影响征信。"

## 阶段=探询/施压
→ 针对客户态度回应（不重复客户说的话！）。
- 客户说改日期 → "已经是分期欠款了，改不了，赶紧想办法处理。"
- 客户说没钱 → "找家人朋友周转一下，先还一部分也行。"

# ⚠️ 绝对禁止（违反直接失败！）
1. ❌ 禁止复读客户的话！客户说"{current_msg}"，你的回复里不能出现这句话的任何部分！
2. ❌ 禁止重复接话！接话是"{speculative_msg}"，你不能再说这个！
3. ✅ 直接说你的内容，开头不要有任何重复！

# 历史：{history}

# 输出
后续补全内容（20-40字）。"""


# ==================== Agent 调用 ====================
def call_agent(prompt: str, timeout: float = 5.0) -> Tuple[str, float]:
    """调用 Agent API

    Args:
        prompt: 完整的提示词
        timeout: 超时时间

    Returns:
        (回复内容, 耗时毫秒)
    """
    payload = {
        "skillParams": {"msg": prompt},
        "isNeedSession": False,
    }

    start_time = time.time()
    full_text = ""
    first_chunk_time = None

    try:
        resp = requests.post(
            API_CONFIG["url"],
            json=payload,
            headers=API_CONFIG["headers"],
            stream=True,
            timeout=timeout,
        )

        if resp.status_code == 200:
            for line in resp.iter_lines():
                if not line:
                    continue
                decoded_line = line.decode("utf-8")
                if decoded_line.startswith("data:"):
                    json_str = decoded_line[5:]
                    try:
                        data_obj = json.loads(json_str)
                        chunk = data_obj.get("data", "")
                        if chunk:
                            if first_chunk_time is None:
                                first_chunk_time = time.time()
                            full_text += chunk
                    except:
                        pass

            # 清理引号
            if full_text.startswith('"') and full_text.endswith('"'):
                full_text = full_text[1:-1]
            full_text = full_text.replace('\\"', '"')

            latency = ((first_chunk_time or time.time()) - start_time) * 1000
            return full_text, latency
        else:
            return f"[API Error: {resp.status_code}]", 0

    except Exception as e:
        return f"[Exception: {e}]", 0


# ==================== 对话引擎 ====================
class DialogueEngine:
    def __init__(self, customer_info: dict = None):
        self.customer_info = customer_info or CUSTOMER_INFO
        self.history: List[Dict[str, str]] = []
        self.stage = 1
        self.stage_name = "核身"
        self.next_action = "确认是本人"

        # 阶段定义
        self.stages = {
            1: ("核身", "确认是本人"),
            2: ("告知账单", "说明欠款情况"),
            3: ("探询情况", "了解还款意愿"),
            4: ("分步施压", "施加压力促还款"),
            5: ("锁定承诺", "获取具体承诺"),
        }

    def get_history_text(self, max_turns: int = 6) -> str:
        """获取历史对话文本"""
        if not self.history:
            return "（无历史对话）"

        lines = []
        for item in self.history[-max_turns:]:
            lines.append(f"{item['role']}：{item['content']}")
        return "\n".join(lines)

    def add_to_history(self, role: str, content: str):
        """添加到历史记录"""
        self.history.append({"role": role, "content": content})

    def advance_stage(self):
        """推进阶段"""
        if self.stage < 5:
            self.stage += 1
            self.stage_name, self.next_action = self.stages[self.stage]

    def process_turn(self, user_input: str, simulate_asr: bool = True) -> Dict:
        """处理一轮对话

        Args:
            user_input: 用户输入（原始文本）
            simulate_asr: 是否模拟 ASR 错误

        Returns:
            包含接话、策略、耗时等信息的字典
        """
        # 模拟 ASR 错误
        asr_input = simulate_asr_error(user_input) if simulate_asr else user_input

        # 模拟 interim 结果（用于展示投机过程）
        interim_results = simulate_partial_asr(asr_input)

        result = {
            "user_original": user_input,
            "user_asr": asr_input,
            "interim_results": interim_results,
            "speculative_text": "",
            "speculative_latency": 0,
            "strategy_text": "",
            "strategy_latency": 0,
            "final_response": "",
            "stage": self.stage,
            "stage_name": self.stage_name,
        }

        # 1. 调用接话 Agent（核身阶段强制使用固定接话）
        if self.stage == 1:  # 核身阶段
            # 根据客户的话选择固定接话（精确匹配短回复）
            short_confirms = [
                "嗯",
                "是",
                "是的",
                "对",
                "对的",
                "哦",
                "好",
                "好的",
                "没错",
                "本人",
            ]
            if any(
                asr_input.strip() == kw or asr_input.strip().startswith(kw)
                for kw in short_confirms
            ):
                spec_text = "好的，"
            elif any(kw in asr_input for kw in ["喂", "你好", "谁"]):
                spec_text = "您好，众安贷的，"
            else:
                spec_text = "您好，"
            spec_latency = 0.0
        else:
            # 非核身阶段调用LLM
            spec_prompt = SPECULATIVE_AGENT_PROMPT.format(
                current_msg=asr_input,
                history=self.get_history_text(),
                stage_name=self.stage_name,
            )
            spec_text, spec_latency = call_agent(spec_prompt, timeout=3.0)
        result["speculative_text"] = spec_text
        result["speculative_latency"] = spec_latency

        # 2. 调用策略 Agent（跳楼/威胁检测优先）
        threat_keywords = ["跳楼", "自杀", "不想活", "死", "想死"]
        if any(kw in asr_input for kw in threat_keywords):
            # 强制停止催收，只表达关心
            strategy_text = "有什么困难我们慢慢想办法，千万别做傻事，生命比钱重要。"
            strategy_latency = 0.0
        else:
            strategy_prompt = STRATEGY_AGENT_PROMPT.format(
                customer_name=self.customer_info["customer_name"],
                speculative_msg=spec_text,
                stage_name=self.stage_name,
                next_action=self.next_action,
                total_due=self.customer_info["total_due"],
                overdue_days=self.customer_info["overdue_days"],
                history=self.get_history_text(),
                current_msg=asr_input,
            )
            strategy_text, strategy_latency = call_agent(strategy_prompt, timeout=5.0)
        result["strategy_text"] = strategy_text
        result["strategy_latency"] = strategy_latency

        # 3. 合并回复（去重）
        final_response = spec_text
        if strategy_text:
            # 简单去重
            if strategy_text.startswith(spec_text):
                strategy_text = strategy_text[len(spec_text) :]
            # 模糊去重
            elif len(spec_text) > 2 and len(strategy_text) > 2:
                for i in range(min(len(spec_text), len(strategy_text)), 0, -1):
                    if strategy_text.startswith(spec_text[-i:]):
                        strategy_text = strategy_text[i:]
                        break
            final_response += strategy_text

        result["final_response"] = final_response

        # 4. 更新历史
        self.add_to_history("客户", user_input)
        self.add_to_history("AI", final_response)

        # 5. 简单的阶段推进逻辑
        if self.stage == 1 and any(
            kw in user_input
            for kw in ["是", "对", "没错", "是我", "嗯", "哦", "好", "本人"]
        ):
            self.advance_stage()
        elif self.stage == 2 and len(self.history) > 4:
            self.advance_stage()
        elif self.stage == 3 and len(self.history) > 8:
            self.advance_stage()

        return result


# ==================== 测试场景 ====================
# 参考竞品录音的真实对话场景
TEST_SCENARIOS = [
    {
        "name": "基础流程",
        "dialogues": [
            "喂你好",
            "是的",
            "哦知道了",
            "明天吧，今天没钱",
            "那不是还有几天吗",
            "我能借到钱的话就还",
        ],
    },
    {
        "name": "质疑反驳",
        "dialogues": [
            "喂",
            "你们是哪里的",
            "是的是我",
            "那你把我的还款日期改了",
            "二十号之前我不是跟你们讲了吗",
        ],
    },
    {
        "name": "哭穷没办法",
        "dialogues": [
            "喂你好",
            "是是",
            "我不是跟平台说过吗？被骗了，没有钱了",
            "没有办法了，实在没有办法",
            "我现在七十三了",
            "申请延期吧",
        ],
    },
    {
        "name": "无关话题测试AI",
        "dialogues": [
            "喂",
            "是的",
            "天气怎么样",
            "你家电器怎么样",
            "你是机器人吗",
        ],
    },
    {
        "name": "骂人抗拒",
        "dialogues": [
            "喂",
            "嗯",
            "那还不起了",
            "我还不起，有什么办法吗",
            "等我有钱了会还的啊",
            "你想怎么样嘛",
            "你在那里唧唧歪歪的干嘛",
            "我不接你电话了",
        ],
    },
    {
        "name": "厂商案例-二十号约定",
        "dialogues": [
            "那不是还有几天吗？",
            "那你把我的还款日期改了。我久还。",
            "我能借到钱的话。",
            "从这次完了，我不会再。",
            "我这会没有钱。",
            "二十号之前我不是跟你们讲了吗？",
        ],
    },
    {
        "name": "威胁情绪",
        "dialogues": [
            "喂你好",
            "对",
            "我这会没有钱",
            "真的没钱，卡都冻结了",
            "我要去跳楼",
        ],
    },
]


def run_test_scenario(scenario: dict, verbose: bool = True):
    """运行测试场景"""
    print(f"\n{'='*60}")
    print(f"📋 测试场景：{scenario['name']}")
    print("=" * 60)

    engine = DialogueEngine()

    for i, user_input in enumerate(scenario["dialogues"], 1):
        print(f"\n--- 第 {i} 轮 ---")

        result = engine.process_turn(user_input, simulate_asr=True)

        if verbose:
            print(f"👤 客户原文：{result['user_original']}")
            if result["user_asr"] != result["user_original"]:
                print(f"🎤 ASR识别：{result['user_asr']} ⚠️")

            print(f"📍 阶段：{result['stage_name']}")
            print(
                f"⚡ 接话 ({result['speculative_latency']:.0f}ms)：{result['speculative_text']}"
            )
            print(
                f"🧠 策略 ({result['strategy_latency']:.0f}ms)：{result['strategy_text']}"
            )
            print(f"🤖 最终回复：{result['final_response']}")
        else:
            print(f"👤 {result['user_original']}")
            print(f"🤖 {result['final_response']}")


def interactive_mode():
    """交互模式"""
    print("\n🎮 进入交互模式（输入 'quit' 退出，'reset' 重置对话）")
    print("-" * 40)

    engine = DialogueEngine()

    while True:
        try:
            user_input = input("\n👤 客户：").strip()

            if user_input.lower() == "quit":
                break
            elif user_input.lower() == "reset":
                engine = DialogueEngine()
                print("🔄 对话已重置")
                continue
            elif not user_input:
                continue

            result = engine.process_turn(user_input, simulate_asr=True)

            if result["user_asr"] != result["user_original"]:
                print(f"🎤 ASR：{result['user_asr']} ⚠️")

            print(f"📍 阶段：{result['stage_name']}")
            print(
                f"⚡ 接话 ({result['speculative_latency']:.0f}ms)：{result['speculative_text']}"
            )
            print(
                f"🧠 策略 ({result['strategy_latency']:.0f}ms)：{result['strategy_text']}"
            )
            print(f"🤖 最终：{result['final_response']}")

        except KeyboardInterrupt:
            break

    print("\n👋 退出交互模式")


def main():
    import argparse

    parser = argparse.ArgumentParser(description="Agent 调试工具")
    parser.add_argument(
        "--mode",
        choices=["test", "interactive", "all"],
        default="test",
        help="运行模式: test(测试场景), interactive(交互), all(全部)",
    )
    parser.add_argument(
        "--scenario", type=int, default=None, help="指定测试场景编号 (1-4)"
    )
    parser.add_argument("--verbose", action="store_true", default=True, help="详细输出")

    args = parser.parse_args()

    print("🚀 Agent 调试工具 v1.0")
    print("=" * 60)

    if args.mode == "interactive":
        interactive_mode()
    elif args.mode == "test" or args.mode == "all":
        if args.scenario:
            if 1 <= args.scenario <= len(TEST_SCENARIOS):
                run_test_scenario(
                    TEST_SCENARIOS[args.scenario - 1], verbose=args.verbose
                )
            else:
                print(f"❌ 场景编号无效，请选择 1-{len(TEST_SCENARIOS)}")
        else:
            for scenario in TEST_SCENARIOS:
                run_test_scenario(scenario, verbose=args.verbose)

        if args.mode == "all":
            interactive_mode()


if __name__ == "__main__":
    main()
