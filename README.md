# 疲劳台录波卷

采集、整理和质检线程共用一个 `rackwave.Store`。一个目录同时由一个实例打开。退出实例前关闭读点。使用 Python 3 标准库。

- `Store(directory, capacity=384 * 2**20)` 打开或创建卷。`capacity` 单位为字节。
- `store.put(key, chunks, size)` 收一个非空录波块。键是至多 128 个 UTF-8 字节的非空字符串，禁止空字符。`size` 是块的原字节数。`chunks` 产生非空、偶数长度且不超过 64 KiB 的 `bytes`。每个样点占两字节，为小端有符号整数。成功返回持久确认序号，从 1 递增。输入长度不符抛 `ValueError`，空间不足抛 `VolumeFull`。这两种情况均无确认，也不改变原值。
- `store.flush()` 把已确认的待刷记录落表，返回表号。没有待刷记录返回 `None`。`store.compact(pause=None)` 整理已刷录波，返回结果表号。没有结果表返回 `None`。给出 `pause` 时，整理仍在办理期间调用该回调一次。
- `store.snapshot(lower=None, upper=None)` 固定开点结果，范围左闭右开。`None` 表示该端不限。`point.read(limit=65536)` 返回一个块内的 `Piece`，从未读位置开始，最多返回 `limit` 字节。`limit` 是 2 至 65536 的偶数。返回对象包含 `key`、从零开始的块内字节 `offset`、原始 `data`、整块 `peak_to_peak` 和块末标志 `last`。块按键升序。读完返回 `None`。读点支持 `close()` 和 `with`。
- `store.payload_usage()` 返回当前载荷逻辑字节数和实例启动以来的峰值。卷的载荷文件和临时载荷均计量，已删但仍打开的载荷同样占卷。同一个文件按一份计量。索引和日志是核账元数据。
- `store.withdraw(key, through, pause=None)` 撤掉该键截至 `through` 的录波。`through` 是从 1 到当前最大确认号的整数，非法参数抛 `ValueError`。成功返回 `(key, through)`，同参重办领回同一回执。给出 `pause` 时，在凭据已生效、实盘仍待清理时调用。废样停止交付后，开着的读点仍续交开点时其余各键的原样。卷上的清除按逻辑载荷核对。

## 整理班次

初始卷两个包各含六个 16 MiB 块。每个键可以有多版。开窄范围读点时 A、B、C 的应见版本分别是 A2、B2、C2。读完 A2 前 8 MiB 后停读。采集确认 A3、B3、C3，整理在尚未完成时暂停。采集再确认 U、V、W，此时打开第二读点。整理完成后，在旧点恢复前继续确认十二个 16 MiB 块。旧点续读 A2 后半、B2 和 C2。第二点仍见 A3、B3、C3、U、V、W、X0、Y1。新查询还见后来十二块。脚本用不同原字节核对各块和峰峰值。载荷以卷内逻辑长度之和的峰值计量，常驻内存以库与夹具初始化入口处读取的进程原生峰值为基准，随后计同一进程的峰值增量。

强停轮使用独立原卷。在已确认初始录波和三块更正后，让子进程整理。试验用 `Store(..., compact_short_write=callback)` 在整理发布记录的真文件上只写入一段前缀，同步该段后回调。回调参数是起点、实写前缀长度及原记录长度。父进程观察完成的前缀后强停子进程。随后在原目录核对已确认录波、继续整理和采样，再重开核对新增块。

`python3 -B incident.py --case all` 运行两轮原整理事故。`python3 -B -m unittest -v test_store` 运行原套件。

## 撤样班次

四次依次收 A 及一个不同的 B 键，两块一起落表。最后一次确认的 A 是撤样上界。在线轮在旧点读到 A 中途后办理撤样。清理等待时写入同键复测，记录实际确认号及两个读点。另用小卷分别在撤样凭据短写、实盘只清了一部分和已收到回执后强停。每轮重开对应的原目录。

`Store(..., withdraw_short_write=callback)` 是实写凭据前缀并同步后的故障观察入口，回调参数为文件内起点、前缀长度和完整长度。`Store(..., withdraw_cleanup=callback)` 供夹具在实盘出现可观测的清理进度后暂停，回调无参数。部分清理轮从盘面确认尚有废样且已清掉一部分后强停。两个回调在普通运行中均省略。

`python3 -B withdrawal_incident.py --case all` 跑在线和三个强停对照，也可用 `live`、`short`、`partial` 或 `settled` 单跑。`serial` 展示旧卷读回、普通办结和回执重领。两套事故入口都以退出码 1 报告业务结果偏差，以退出码 2 报告夹具异常。

## 剪补班次

`store.splice(key, first, removed, chunks, size)` 对已存在的录波剪补。`first` 是从零开始的样点下标，`removed` 是删除的样点数，`size` 是替换的字节数。允许零长度删除或空替换。片段沿用 `put` 的约定。键不存在、区间越界、长度非法或结果为空时抛 `ValueError`，保留原值和原确认号。空间不足抛 `VolumeFull`。

`Store(..., compact_published=callback)` 的无参回调供夹具观察整理发布已完整同步且整理尚未返回的时刻。未注入中断的普通调用省略该参数。

从仓库根目录运行 `python3 -B splice_incident.py --case all` 可观察在线剪补、读点续读和两种真实中断后的同卷读回。单轮入口为 `serial`、`live`、`short` 和 `published`。`python3 -B verify.py` 保留剪补前的回归入口。`.pointwise-runtime.json` 的版本为 1，kind 为 cli。setup 保存准备命令的 argv 列表，verify 和 demo 各是一组 argv。verify 核对原回归和剪补班次，demo 打印实际确认、读回结果和载荷计量。
