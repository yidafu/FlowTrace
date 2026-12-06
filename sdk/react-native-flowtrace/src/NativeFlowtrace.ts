import type { EventEmitter } from 'react-native/Libraries/Types/CodegenTypes';
import { TurboModuleRegistry, type TurboModule } from 'react-native';

/**
 * TurboModule codegen spec（05 §2.4，决策 D21 桥最小面）：
 * 只走控制面 + 事件 + 只读诊断查询 + token 请求/响应桥；轨迹点流与批字节全程原生，永不过桥。
 * 复杂类型一律 JSON 字符串过界（K/N 导出头只出现「字符串/原语入参 + 回调」）。
 */

/** 桥事件统一载荷：type 快筛 + 变体字段 JSON 字符串。 */
export interface FlowtraceEventPayload {
  type: string;
  payload: string;
}

export interface Spec extends TurboModule {
  /** 初始化（重建 client；configJson 与 KMP FlowtraceConfig 字段一一对应，缺省由 KMP 兜底）。 */
  initialize(configJson: string): Promise<void>;
  /** 开始采集与上报。 */
  start(sessionId?: string, taskId?: string): Promise<void>;
  /** 停采集与上报，队列保留。 */
  stop(): Promise<void>;
  /** 围栏入参 JSON：{id, latQ, lngQ, radiusM}（坐标 ×1e7 量化，由 JS 门面换算）。 */
  addGeofence(json: string): Promise<void>;
  // 注意：codegen 不对 ObjC 保留字改名，spec 参数避开 `id`
  removeGeofence(fenceId: string): Promise<void>;
  /** 手动触发上报；channel 缺省 realtime，force=true 跳过补传 WiFi/充电准入。 */
  flush(channel?: string, force?: boolean): Promise<void>;
  /** 清未上报点，返回清除行数。 */
  purgePending(): Promise<number>;
  /** 清全部本地点（含 SENT 历史），返回清除行数。 */
  purgeAll(): Promise<number>;
  /** 只读诊断查询（管理面例外，≤1000 行 JSON）。 */
  getDiagnostics(): Promise<string>;
  inspectQueryPoints(filterJson: string): Promise<string>;
  /** 无此行时返回字符串字面量 "null"。 */
  getPoint(pointId: string): Promise<string>;
  getBatch(batchId: string): Promise<string>;
  getQueueStats(): Promise<string>;
  /** 回应 token-request 桥事件（§2.5）；token 缺省 = provider 失败，原生侧按上报失败进退避。 */
  resolveToken(requestId: string, token?: string): void;
  /** 仅 iOS：宿主 AppDelegate 启动期直调 FlowtraceBootstrap（时序硬约束）；JS 侧调用已过晚，返回注册结果。 */
  iosRegisterBackgroundTasks(): Promise<boolean>;
  /** 仅 iOS：围栏冷启动交付转发；返回是否 location 触发拉起（围栏事件由 CLLocationManager 自动重投）。 */
  iosHandleLaunchOptions(json: string): Promise<boolean>;
  /** 事件：status / upload / mode / geofence / queue-depth / error / token-request（桥内部事件）。 */
  readonly onEvent: EventEmitter<FlowtraceEventPayload>;
}

export default TurboModuleRegistry.getEnforcing<Spec>('Flowtrace');
