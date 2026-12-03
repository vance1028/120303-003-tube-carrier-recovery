# 医院气动物流的管段占用与载筒找回

## 现场资料

这里的设备及业务记录均为合成数据，供本机联调。每个数据流内的来件顺序以文件为准，设备原始读数和不同终端的时序字段各自保留。

`network` 是设备线路，`segments` 的 `directionPool` 相同表示共用物理管段；同一 `buffer` 只能停一个筒，缺失该字段的节点无停车证明。带 `scan` 的站点能读载筒封签，`beam` 仅给出方向和通过边沿。`signals` 中的 `boot` 切换后 `seq` 可重用。控制器接受方向命令后还会给出独立的到位消息；缺失到位消息不能证明方向。现场的 `recoveries` 能证明实物从某处移出，但只包含所取载筒与所在点。
设备侧的 `direction-requested` 只代表控制器接受过换向请求，`direction-ready` 才代表现场到位。一个计数脉冲没有身份。非缓存站只能经过，不能持有尚未继续发出的载筒。设备线路图中没有列出的方向不可行。
`confirmedStops` 来自站点的独立封签读头，`at` 是现场人工标记的共同演练时间，可与控制器来件分批发送。`requests` 中另有同向请求与受目的站缓冲位制约的请求。

`controlZones` 标有两栋楼的管段主控及只允许靠一端宣布停稳的单元。`zoneSignals` 中 `handover` 为进界状态，`occupied` 为带 `slot` 的可区分分隔点，`seal-scan` 才证明具体载筒位置或到站。`routed` 是执行器到位事实，`permit-ack` 是发令台收到许可事实。两端不共享 `boot` 或 `seq`。演练的跨楼栋段 `hn` 无中途停车位。

## 运行

使用 Node.js 24 与 npm，无需安装第三方服务或 npm 包。用以下命令查看设备来件并检查资料和联调发送端。

    npm test
    node tools/device-feed.mjs show inputs.json signals

发送端接收 JSON 文件中的对象数组。每次请求向提供的本机地址发送一个 `{stream, record}` JSON。使用 `send` 动作，并在流名后传入本机接收地址，即可将来件依文件顺序逐条送达。接收端的非 2xx 响应会停止发送。

## 本地终端通讯

设备替身监听本机回环地址。可在不同终端分别运行，端口 0 时输出系统分配的端口。

    node tools/fixture-peer.mjs inputs.json

通讯使用 TCP，一行一个 UTF-8 JSON 对象。来件流可按记录偏移读取，相同偏移重复读取得到相同记录。发给替身的请求包含 `op`、`stream`、`offset`、`limit`。读取用 `op=poll`，`offset` 从 0 开始，`limit` 是本次最大记录数。设备逐行返回 `kind=input`、`stream`、`offset` 与原 `record`。一页最后以 `kind=end` 返回 `next` 与 `complete`。偏移只是传输位置，各现场设备的消息身份以资料字段为准。

发出控制或办理送达命令时使用 `op=command`，附请求 `id` 与业务 `data`。终端把收到的原命令写到标准输出，并回复同一 `id` 的 `kind=transport-ack`。该收讫回执仅表示终端收到字节。业务状态、动作结果或实物证明仍以对应现场来件为准。

可把不同时间到达的记录放在一个文件的不同数据流中，也可为各设备进程提供不同资料文件。替身只交换所给来件，不推导设备动作或业务结果。基线测试会启动本机 TCP 及 HTTP。
