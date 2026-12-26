# NOMOS Core

NOMOS Core 是一个可信本机上的模拟交易内核。它接收宿主授权的交易意图，执行风险判断和模拟成交，并保留可恢复的权威账本。仓内也提供可独立使用的通用计算宿主。此基线的运行范围为 PAPER 模拟和合成输入。

## 首次验证

使用 Linux、CPython 3.12 及支持 STRICT、WAL 和可靠文件锁的本机 SQLite 环境。在仓库根目录运行：

```sh
python3 -I -S -B core_check.py
```

自检使用标准库、临时目录和固定样本，最后输出 `PAPER Core checks passed`。它演练通用节点挂载、任务执行与撤权，以及模拟成交、账本重开、检查点读回和只读分发。入口中的 `generic()` 和 `finance()` 是可直接执行的接入示例。

需要运行仓内回归时，先准备开发依赖。测试以回环地址和合成数据运行。

```sh
python3 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-test.lock
PYTHONPATH=offline PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 \
  .venv/bin/python -B -m pytest -p no:cacheprovider -q
```

有已审核的兼容 wheel 目录时，给安装命令加上 `--no-index --find-links /path/to/wheels`。运行自检无需安装测试依赖。

## 从哪里读代码

| 需要理解 | 入口 |
| --- | --- |
| 宿主如何开账、授权和接收意图 | [Core 和 Part](octavius/dc/runtime.py) |
| 报价、意图、风险和最终入账 | [输入契约](octavius/dc/contracts.py)、[业务模型](octavius/dc/model.py)、[模拟执行器](octavius/execution/executor.py) |
| 单写者、同键查询与账本恢复 | [交易日志](octavius/dc/journal.py)、[持久化写者](octavius/core/_fill_writer.py)、[离线检查](octavius/dc/inspection.py) |
| 通用节点如何运行 | [通用宿主](octavius/dc/general.py)、[任务队列](octavius/dc/tasks.py) |
| 接入约束、故障处理和封版来源 | [维护说明](CORE.md) |

`octavius` 是此基线的 Python 导入名。在产品文档中统一使用 NOMOS Core、Part 和计算节点。
