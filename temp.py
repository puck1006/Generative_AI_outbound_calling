def check_call_valid(msg=""):
    # 去除输入字符串两端的空格
    trimmed_input = msg.strip() if msg else ""
    trimmed_input = trimmed_input.replace("CUSTOMER :timeout", "").replace("CUSTOMER:timeout", "").replace("AI : null","").replace("\\n", "\n")
    trimmed_input=trimmed_input.replace ("AI :", "坐席:").replace("CUSTOMER :", "客户:")


    # Filter lines based on the specified condition
    lines = trimmed_input.split('\n')
    kept_lines = []
    for line in lines:
        is_customer_line = "【客户】:" in line or "客户:" in line
        has_sensitive_info = "透露身份及银行信息" in line
        if not (is_customer_line and has_sensitive_info):
            kept_lines.append(line)
    filtered_msg = '\n'.join(kept_lines)

    if not ("【客户】:" in trimmed_input or "客户:" in trimmed_input):
        return 'F'

    # Check if all customer messages are "timeout"
    check_lines = trimmed_input.split('\n')
    customer_contents = []
    for line in check_lines:
        if line.startswith("客户:"):
            customer_contents.append(line.split("客户:", 1)[1].strip())
        elif line.startswith("【客户】:"):
            customer_contents.append(line.split("【客户】:", 1)[1].strip())

    if customer_contents and all(content == "timeout" for content in customer_contents):
        return 'N'

    if any(keyword in trimmed_input for keyword in ['正在通话中', '留言', '超时', '机主', '无人接听',
        '转达', '来电秘书', '爱莫能助', '助理', '感谢', "很抱歉", '呼叫', '不方便接电话',
        '喂，你好，你有什么事？', '您继续说。', '你说这么多，就是想要还钱吧？',
        '那现在账户有产生罚息吗', '额度是实时恢复的吗？', '如果没有及时还款，会对征信造成影响吗？',
        '如果今天处理好，对征信会造成影响吗？', '需要缴纳滞纳金吗？', '请问您是哪位？',"联系的用户","无法接通",
        '想请问一下逾期利息的具体数额是多少', '还有其他需要补充的吗','秘书','转告','重新录制',"请按1","请不要挂机","您拨打的","联系的用户无法接通", "主正在忙碌中", "你尝试联系的用户", "请留下你的姓名和来电原因", "挂断即可", "您和来电原因",'什么时间之前','小易通','刚刚说的我都记下了',
        "尝试联系","智能人员","致语音留言","你的姓名","召唤师","来电一直","我现在没有时间看到你的电话","暂时没办法去看"]):
      return 'Y'
    
    return 'other'