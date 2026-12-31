# 策略侧 K 线 buffer

状态：provider 侧的订阅、实时 K 线和 `/k_line_history` 历史接口已实现，见
[`architecture/market_data_provider.md`](../architecture/market_data_provider.md)「K 线」。历史不再写进 ring，由策略自己通过
`KlineHistoryClient` 拉取并与实时 K 线合并。本文件只剩**真实策略**还没写的 buffer；`latency_analyzer` 不维护 K 线 buffer，只把实时 K 线当作普通行情记录延迟，不做交易决策，所以不在这个仓库实现策略侧 buffer。

## buffer

每个 instrument 一个 buffer（例如 `VecDeque<Kline>`），长度固定为 `K_LINE_HISTORY_LENGTH`；不同 instrument 不能混在一个 Vec 里。

`on_k_line` 的逻辑：

```text
if len(buffer) < K_LINE_HISTORY_LENGTH:
    insertion_sort_insert(new)      # 按 start 排序；同一 start 只保留一条
else:
    if new.start == buffer[-1].end:
        buffer.append(new)
        buffer.popleft()
    else if buffer.contains_start(new.start):
        # 重复的旧 K 线，忽略
    else:
        # 缺口或无法解释的乱序：清空该 instrument 的 buffer，用之后的实时 K 线重新攒
        buffer.clear()
        buffer.append(new)
```

细节：

- `end` 是左闭右开的 `open + 5m`，所以“下一条”满足 `new.start == last.end`。
- `contains` 必须按 `start` 比较，不能比较整个 `Kline`：历史与实时的 `latency_metric`、`exchange_time_nanoseconds` 不同。
- `insertion_sort_insert` 必须按 `start` 去重，否则历史最后一条和实时第一条重复时会插入两条。
- buffer 满了以后不再做完整插入；遇到缺口按上面的“清空重建”处理。
- 只有攒够 `K_LINE_HISTORY_LENGTH` 条且连续时才允许交易。

## 测试

- 未满时插入排序、按 `start` 去重。
- 满了以后追加、重复忽略、缺口清空重建。
- `K_LINE_HISTORY_LENGTH` 未满或中间有缺口时不允许交易。
