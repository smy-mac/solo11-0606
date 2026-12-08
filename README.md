# interval-span-map

这是一个持久的半开区间覆盖映射。每个目录保存一张从空开始的映射。坐标采用有符号 64 位整数，标签是最多 64 字节的字节串。批次内后操作覆盖先操作，区间按照起点排序，相邻且同标签的区间在树中合并。两个区间之间有空隙时保持分离。窗口结果会裁剪到查询范围，点查询用 `null` 表示空隙，空字符串编码的空标签是有效值。最小坐标可以覆盖，最大坐标只能作右端点或作为空隙被查到。空操作仍验证全部参数，成功提交也增加一次版本。

## 启动与读写

需要 Python 3.11 或更高版本的 Unix Python 标准库。以下命令从源码目录运行。数据和日志位于新建的临时目录。

```sh
DATA=$(mktemp -d)
python3 -B -m interval_span_map serve --dir "$DATA" --port 0 >"$DATA.ready" 2>"$DATA.err" &
SUPERVISOR=$!
while [ ! -s "$DATA.ready" ] && kill -0 "$SUPERVISOR" 2>/dev/null; do sleep 0.1; done
PORT=$(python3 -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["port"])' "$DATA.ready")
printf '%s\n' \
  '{"op":"apply","expected":0,"operations":[{"op":"assign","lo":-8,"hi":10,"tag":"YQ=="},{"op":"clear","lo":2,"hi":4}]}' \
  '{"op":"status"}' | python3 -B -m interval_span_map client --port "$PORT"
```

另一个进程可以固定视图并用同一连接查询。`pin` 返回的随机句柄通过该连接传回。

```sh
python3 -B - "$PORT" <<'PY'
import sys
from interval_span_map.service import Client

with Client(int(sys.argv[1])) as conn:
    view = conn.request('pin')['view']
    print(conn.request('point', view=view, x=2))
    print(conn.request('window', view=view, lo=-3, hi=6))
    print(conn.request('release', view=view))
PY
printf '%s\n' '{"op":"compact"}' '{"op":"status"}' |
  python3 -B -m interval_span_map client --port "$PORT"
kill -TERM "$SUPERVISOR"
wait "$SUPERVISOR"
```

用同一 `DATA` 重新执行启动命令即可恢复，版本保持为 1。`compact` 改变文件代号并保留逻辑版本。状态里的 `page_end` 和 `wal_end` 是已提交文件末端的字节位置。`managed_bytes` 包含当前代、未回收旧代和暂存文件的实测长度，提交或回收期间可观察到变化。`pending_bytes` 是等待回收的已退役文件长度，`reclaimed_bytes` 和页读、命中、分裂、合并、重整写入计数为本进程累计值。

引擎也可嵌入进程。用 `with Store(path) as store:` 打开独占目录，调用 `apply(expected, operations)` 和 `compact()`。为每个调用方创建独立的 `owner = object()`，将其与 `pin(owner)` 返回的句柄一起传给 `point`、`window` 和 `release`。`disconnect(owner)` 清除该调用方余下的视图，`collect()` 回收无引用的旧代。嵌入程序在关闭前应等待自己的调用退出，且可给读写方法传入以 `time.monotonic()` 为基准的 `deadline`。

## 协议与限额

服务仅监听 `127.0.0.1`，完成恢复后输出就绪 JSON。每帧由 4 字节大端无符号长度和 UTF-8 JSON 组成，双向都限制为 1 MiB。请求和应答依次收发，每连接最多有一个未完成请求。CLI 在同一连接逐行读写 JSON。`apply` 需提供 `expected` 和 1 至 16 项 `operations`，每项是 `{"op":"assign","lo":…,"hi":…,"tag":…}` 或 `{"op":"clear","lo":…,"hi":…}`。`tag` 使用标准且含正确填充的 Base64。`point` 接受 `view`、`x`，`window` 接受 `view`、`lo`、`hi`，`release` 接受 `view`。`pin`、`compact` 和 `status` 无额外字段。

- `invalid` 表示参数非法，`conflict` 表示预期版本已过时，`busy` 表示目录已锁定、连接或变更队列已满、或服务正在停止。
- `capacity` 表示超限，`view_expired` 表示视图不可用，`timeout` 表示操作在仍可取消时超过期限。
- `result_unknown` 或应答丢失表示客户端需要查询状态及数据核对结果。CLI 不重投。提交进入 I/O 阶段后发生错误会停止接纳，重启时以耐久根裁决。
- `corrupt` 表示文件边界、校验或树结构无效。应保留目录以供检查。

每个批内根最多 4096 个活区间，候选最多 4096 页，缓存 256 页。启动逐帧流式验证，查询迭代页，重整最多收集一棵活动树，三者的私有工作空间均受 32 MiB 预算约束。目录最多 64 个受管文件，逻辑长度合计最多 128 MiB。普通写入按候选共存峰值在 80 MiB 接纳线预检，单代 WAL 上限 4 MiB。重整同样预留新旧代共存空间。限额拒绝在持久化候选以前完成。每个服务最多 8 个连接、6 个视图、1 个执行中变更及 2 个排队变更。空闲和视图期限为 120 秒，帧读取、帧写入、排队和查询各限 5 秒，变更应答限 30 秒，启动限 45 秒。发布前可以取消尚未进入耐久写入的变更。关闭停止接纳，取消排队并断开连接，等待执行中的调用。监督进程在 10 秒关闭宽限结束后强制终止仍未退出的服务进程。

## 文件格式与恢复

所有磁盘整数均为大端。空树用页号 0 表示。每代有 `<代号>.pages` 和 `<代号>.wal`，页号从 1 开始且永不原地修改。页固定为 4096 字节，头是 `ISP1`、两个 64 位无符号字段（代号和页号）、8 位层级和 16 位项数。叶项由两个 int64 端点、一个标签长度字节及补零至 64 字节的标签组成。内节点项存储子树最小左端点、最大右端点及 64 位子页号。每页最多 48 项，非根页至少 24 项，页末 4 字节保存其余页字节的 CRC32。未使用的字节补零，子页号小于父页号。查询利用导航键定位前驱，窗口读沿祖先路径按顺序移动。

WAL 帧以 `ISW1` 和 32 位帧长开头，接下来是 9 个无符号 64 位整数，依次为代号、序号、前后逻辑版本、旧根、新根、起止页边界、活区间数。页边界按已写页数计，起点不含、终点包含。随后是候选页按页序计算的 SHA-256 和整帧前缀的 CRC32。序号 0 是检查点。`ROOT` 格式以 `ISR1` 开头，后接 7 个无符号 64 位整数，依次为代号、当前版本、根号、活区间数、已提交页数、已提交 WAL 字节数及检查点版本，最后是 CRC32。`LOCK` 是零字节的独占锁文件。

写入对交叠跨度及邻项做切分、拼接，沿更新路径复制和再平衡页。验证整个候选后先追加并同步 WAL，再追加并同步候选页。新代同步其目录项后，写入并同步 `ROOT.next`，原子替换 `ROOT` 并同步父目录。只有此后才发布内存根。稳定视图保存当时的代和根，正在执行的读独立保有代引用。重整把当前根可达的区间重新排入紧凑新代，引用解除后再删除旧代并同步目录。

启动先检查目录、权威根和文件尺寸，再验证提交区检查点与 WAL 链、页摘要及校验、活动树拓扑及规范化。通过全部检查后才截除半写残尾并清理不可达的受管文件。缺少权威根且目录有数据痕迹时拒绝启动。此协议依赖本地文件系统正确实现独占锁、原子更名以及文件和目录 `fsync`。进程强杀测试覆盖进程中断及重新打开时的裁决，断电耐久性还取决于文件系统和存储设备履行同步保证。

## 离线验证

```sh
python3 -B tools/verify_baseline.py
```

入口在临时副本编译源码，运行标准库测试，启动实际服务并用三个独立客户端执行固定负载。末行 JSON 内嵌测试及子进程日志，报告三个计时轮的吞吐和实际服务 PID 的 `wait4` 进程峰值 RSS。正式验证环境为 2 CPU、2048 MiB、128 PID，外网关闭且允许 TCP 回环。若环境只允许继承的本地套接字对，可用 `ISM_TEST_SOCKETPAIR=1` 运行 IPC 诊断。这会保留本次诊断测量，并以非零状态明确标记正式 TCP 验收缺失。
