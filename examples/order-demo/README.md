# LampOS order cancellation demo

Save [index.html](index.html) and open it locally. The file works offline in a browser with JavaScript disabled. Use the **中文** switch for Chinese.

All three runs say “Order cancelled.” Both tool calls match their fixtures. Choose **A**, **B** or **C** to compare the results.

| Run | What changed | Result |
| --- | --- | --- |
| A · Parallel calls | The stock check reads the order before cancellation takes effect. | Stock stays reserved. |
| B · In sequence | The stock check runs after cancellation. | Stock is released and the customer receives one notice. |
| C · Two notices | The stock service also sends a notice. | Inventory is correct and the customer receives two notices. |

Open **Inspect receipts and scores** for the complete synthetic case, reply, trace and grade. The [Go grader](../../eval/graders/business_state.go) evaluates fixed receipts when the file is generated. Switching panels makes no requests. The [SDK guide](../../sdk/README.md#check-the-final-state-and-count-side-effects) explains how to add these checks to your own cases.

## Reproduce

From the repository root, run the text report or write a new page. The test regenerates the checked-in file and replays each embedded case through the grader.

```sh
go run ./cmd/lamp-eval demo
go run ./cmd/lamp-eval demo --html > examples/order-demo/index.html
go test -run '^TestCancellationDemo' ./cmd/lamp-eval
```

## 中文

下载 [index.html](index.html)，双击打开后选择右上角的 **中文**。浏览器无需联网，也无需启用 JavaScript。

三组回复都说“订单已取消”。切换 A、B、C，比较并行调用、顺序执行和重复通知对库存及客户的影响。展开 **查看工具回执和评分明细**，可以核对每个步骤和评分依据。页面使用固定的模拟数据，生成时由 LampOS 评分，不会操作真实订单。参见[如何编写业务验收题](../../docs/CREATOR_EVAL.md#核对最终状态和副作用)。
