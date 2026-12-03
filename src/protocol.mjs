// 消息协议常量与资料校验。
// 资料中的事实分层（README“现场资料”）：
//   scan / seal-scan / confirmedStops / recoveries —— 带载筒封签，可定位、可签收
//   beam / occupied —— 只有通过边沿或分隔点占用，无身份，不能单独签收
//   direction-requested —— 控制器仅接受换向请求；direction-ready/routed 才是现场到位
//   boot —— 控制器/区站复位，此后 seq 可重用，复位前的事实不再用于当前控制判断

export const STREAMS = new Set([
  'network', 'requests', 'signals', 'recoveries', 'fieldStations',
  'confirmedStops', 'controlZones', 'zoneSignals',
]);

// 控制器（管段主控）消息种类
export const CTRL_KINDS = new Set([
  'boot', 'scan', 'beam', 'direction-requested', 'direction-ready',
]);
// 区站（发令台侧边界设备）消息种类
export const ZONE_KINDS = new Set([
  'boot', 'handover', 'occupied', 'seal-scan', 'routed', 'permit-ack',
]);

export function assertObject(record, stream) {
  if (!record || typeof record !== 'object' || Array.isArray(record)) {
    throw new Error(`数据流 ${stream} 的记录须为对象`);
  }
}

// 发令台与中心服务之间的业务命令（放在 fixture 协议 op=command 的 data 内）。
// transport-ack 只证明字节到达；所有业务结果仍以现场来件为准。
export const CONSOLE_OPS = {
  REQUEST: 'new-request',          // 值班员登记新请求
  EVAL: 'evaluate-request',        // 手动触发一次发筒许可评估
  SIGN: 'sign-off',                // 收发室签收
  LOCATE: 'locate-carrier',        // 查找载筒
  RECOVER: 'register-recovery',    // 登记检修口人工取筒
  SEAL_ROUTE: 'seal-route',        // 扫码后沿安全方向送回收站/目的站
  SET_EXIT_ONLY: 'set-exit-only',  // 管段改只出不进
  CLEAR_EXIT_ONLY: 'clear-exit-only',
  RESUME: 'resume-carrier',        // 安全停点后的本地续运
  INSPECT_PORT: 'inspect-port',    // 检修口视角查询
  BOARD: 'board',                  // 值班员总览
};

// 许可受阻原因（稳定编码，发令台据此展示“哪段因哪个未了事件受限”）
export const BLOCKERS = {
  CARRIER_NOT_AT_ORIGIN: 'carrier-not-at-origin',
  DEST_BUFFER_FULL: 'destination-buffer-full',
  ROUTE_IMPOSSIBLE: 'route-impossible',
  REMOTE_ZONE_DOWN: 'remote-zone-down',
  CONTROLLER_DOWN: 'controller-offline',
  EXIT_ONLY: 'segment-exit-only',
  POOL_RISK: 'pool-position-uncertain',
  OPPOSITE_DIRECTION: 'pool-opposite-direction',
  SEPARATION: 'separation-not-confirmed',
  NO_DOWNSTREAM_STOP: 'no-downstream-stop',
  DIRECTION_NOT_READY: 'direction-not-ready',
  UNKNOWN_CARRIER: 'unknown-carrier',
  REQUEST_FINISHED: 'request-finished',
};
