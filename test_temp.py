from temp import check_call_valid

msg_mixed = "AI: 唯\n客户: 喂。\nAI: 维。您好，请问是王先生嘛？\n客户: timeout\nAI: 您好，今天您已经承诺处理1上面的利分期逾期1天的欠款，但是系统多次扣款仍未成功，您是什么原因还没有还？\n客户: timeout\nAI: 再次提醒您，1办理的利分期账单今天再不处理800元，将在平台产生一条逾期记录，可能影响您在平台的信用，希望重视下您的还款，先不打扰您了，再见。\nAI: 完成并挂机\n"

msg_all_timeout = "AI: 唯\n客户: timeout\nAI: 维。您好，请问是王先生嘛？\n客户: timeout\nAI: 您好，今天您已经承诺处理1上面的利分期逾期1天的欠款，但是系统多次扣款仍未成功，您是什么原因还没有还？\n客户: timeout\nAI: 再次提醒您，1办理的利分期账单今天再不处理800元，将在平台产生一条逾期记录，可能影响您在平台的信用，希望重视下您的还款，先不打扰您了，再见。\nAI: 完成并挂机\n"

print(f"Mixed Result: {check_call_valid(msg_mixed)}")
print(f"All Timeout Result: {check_call_valid(msg_all_timeout)}")