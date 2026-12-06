/**
 * FlowTrace RN 门面（05 §2.1）：createFlowTrace + inspect 只读查询 + 事件订阅 + token 桥消费方。
 * 桥面只走控制面与事件（D21）：轨迹点流与批字节全程原生，永不过桥；JS 挂起不影响采集与上报主链路。
 *
 * 类型字段名与 KMP `FlowtraceConfig` / inspect 行模型的 @Serializable 一一对应；
 * 缺省值由 KMP 兜底（默认值唯一事实源在 commonMain，05 §2.2），TS 层仅镜像类型。
 */
import Flowtrace, { type FlowtraceEventPayload } from './NativeFlowtrace';

// ===== 配置类型（§2.1 + §2.2）=====

/** 单运动档位采样参数（KMP ModeProfileConfig）。 */
export interface ModeProfileConfig {
  intervalMs: number;
  minDistM: number;
}

export interface MotionModesConfig {
  /** 默认 300_000ms / 0m。 */
  still?: ModeProfileConfig;
  /** 默认 20_000ms / 20m。 */
  walk?: ModeProfileConfig;
  /** 默认 10_000ms / 15m。 */
  run?: ModeProfileConfig;
  /** 默认 10_000ms / 10m。 */
  bicycle?: ModeProfileConfig;
  /** 默认 5_000ms / 30m。 */
  vehicle?: ModeProfileConfig;
}

export interface LowBatteryConfig {
  /** 电量阈值（默认 20）。 */
  thresholdPct?: number;
  /** 采样间隔倍率（默认 ×3）。 */
  multiplier?: number;
  /** 降频后间隔上限（默认 60_000ms）。 */
  maxIntervalMs?: number;
}

export interface SamplingConfig {
  modes?: MotionModesConfig;
  lowBattery?: LowBatteryConfig;
  /** 精度劣于此值（米）丢弃；例外：超过 10min 无保留点则收纳。默认 100。 */
  accuracyDropM?: number;
  /** 运动状态切换需连续 N 次原生信号确认（防抖）。默认 2。 */
  motionConfirmCount?: number;
  /** 进入该半径（米）提前提频。默认 300。 */
  geofenceBoostRadiusM?: number;
}

export interface RealtimeConfig {
  /** 初始值；被服务端 data.nextUploadIntervalSec 覆盖，clamp [10,300]。默认 30。 */
  minIntervalSec?: number;
  /** 攒点触发阈值。默认 20。 */
  triggerPoints?: number;
  /** 实时通道单批上限。默认 50。 */
  maxBatchPoints?: number;
  /** 单次上报请求超时。默认 10_000ms。 */
  requestTimeoutMs?: number;
  /** 指数退避 + ±20% 抖动（默认 5s/30s/2min/10min/30min）。 */
  backoffMs?: number[];
}

export interface BackfillConfig {
  requireWifi?: boolean;
  requireCharging?: boolean;
  /** 积压判定点数。默认 200。 */
  minBacklogPoints?: number;
  /** 积压判定最老积压时长。默认 600_000ms。 */
  minBacklogAgeMs?: number;
  /** 补传单批上限。默认 500。 */
  maxBatchPoints?: number;
  /** 网关 body 上限（压缩后）。默认 262_144（256KB）。 */
  maxBatchBytes?: number;
}

export interface QueueConfig {
  /** 未上报行 FIFO 窗口。默认 7 天。 */
  maxAgeDays?: number;
  /** 未上报行 FIFO 上限。默认 100_000。 */
  maxPoints?: number;
  /** SENT 历史行保留窗口。默认 72h。 */
  sentKeepHours?: number;
  /** SENT 历史行上限。默认 20_000。 */
  sentMaxRows?: number;
}

/** 【D23】定位引擎：构建时四选一的 vendor id；'auto' = 无 vendor 模块时的系统引擎。 */
export type LocationProvider = 'auto' | 'gms' | 'baidu' | 'amap' | 'huawei';

export interface FlowTraceConfig {
  endpoint: string;
  /**
   * Bearer token 获取/刷新（§2.5 token 桥：SDK 发 token-request → 这里取回 → resolveToken 回应）。
   * 只存 JS 侧，**永不**进 configJson 过桥。
   */
  tokenProvider: () => string | Promise<string>;
  deviceId: string;
  /** 批头 user_id 必填，须与网关注入的 X-User-Id（JWT sub）一致；全链路 String。 */
  userId: string;
  locationProvider?: LocationProvider;
  appVersion?: string;
  sampling?: SamplingConfig;
  realtime?: RealtimeConfig;
  backfill?: BackfillConfig;
  queue?: QueueConfig;
  /** 撤回授权即清未上报数据（默认 true）。 */
  purgeOnRevoke?: boolean;
}

// ===== 事件类型（§2.1 union + status 变体，与 KMP FlowtraceEvent 7 类对齐）=====

export type FlowTraceEvent =
  | { type: 'status'; started: boolean; authorization: string }
  | { type: 'queue-depth'; depth: number; oldestPendingMs: number | null }
  | {
      type: 'upload';
      channel: string;
      ok: boolean;
      points: number;
      attempts: number;
      nextIntervalSec?: number;
    }
  | { type: 'mode'; mode: string; reason: string }
  | { type: 'geofence'; id: string; event: 'enter' | 'exit'; tsMs: number }
  | { type: 'error'; code: string; message: string; fatal?: boolean };

export type FlowTraceEventType = FlowTraceEvent['type'];

// ===== 只读查询类型（§2.3 inspect 行模型）=====

export type LocalPointStatus = 'INBOX' | 'PENDING' | 'INFLIGHT' | 'SENT';

export interface LocalPointRow {
  id: string;
  sessionId?: string | null;
  taskId?: string | null;
  tsMs: number;
  /** 量化坐标（×1e7）。 */
  latE7: number;
  lngE7: number;
  accuracyCm?: number | null;
  speedMps?: number | null;
  bearingDeg?: number | null;
  altitudeCm?: number | null;
  /** 1=GPS 2=NETWORK（02 §2 LocationSource 缺省映射）。 */
  source: number;
  flags: number;
  status: LocalPointStatus;
  batchId?: string | null;
  batchIdx?: number | null;
  sentAtMs?: number | null;
}

export interface LocalBatchRow {
  batchId: string;
  /** 'realtime' | 'backfill'。 */
  channel: string;
  /** 'open' | 'succeeded' | 'abandoned' | 'discarded'。 */
  status: string;
  pointCount: number;
  attempts: number;
  lastError?: string | null;
  createdAtMs: number;
  updatedAtMs: number;
}

export interface QueueStats {
  inbox: number;
  pending: number;
  inflight: number;
  sent: number;
  oldestPendingMs?: number | null;
  dbBytes: number;
  /** 当前运动档位（still/walk/run/bicycle/vehicle）。 */
  mode: string;
  nextIntervalSec?: number | null;
  lastSuccessAtMs?: number | null;
  lastError?: string | null;
}

export interface PointQueryFilter {
  status?: LocalPointStatus[];
  fromTsMs?: number;
  toTsMs?: number;
  limit?: number;
  cursor?: string;
}

export interface PointPageResult {
  rows: LocalPointRow[];
  nextCursor?: string | null;
}

export interface Diagnostics {
  started: boolean;
  mode: string;
  nextIntervalSec?: number | null;
  queue: QueueStats;
  uploadTotal: number;
  uploadOk: number;
  /** ok / total（total=0 时为 null）。 */
  uploadSuccessRate?: number | null;
  bytesSent: number;
  /** attempt 次数直方图（键为第 N 次失败后的重试，0 = 一次成功）。 */
  attemptsHistogram: Record<string, number>;
  lastError?: string | null;
}

/** 只读 Inspector（§2.3）：查询走原生 SQLDelight 索引，limit 默认 200 上限 1000。 */
export interface TraceInspector {
  queryPoints(filter?: PointQueryFilter): Promise<PointPageResult>;
  getPoint(id: string): Promise<LocalPointRow | undefined>;
  getBatch(id: string): Promise<LocalBatchRow | undefined>;
  getQueueStats(): Promise<QueueStats>;
}

// ===== 门面 =====

/** 围栏入参（度）；过桥前由门面量化为 ×1e7（02 §2）。 */
export interface Geofence {
  id: string;
  lat: number;
  lng: number;
  radiusM: number;
}

export interface FlowTrace {
  start(opts?: { sessionId?: string; taskId?: string }): Promise<void>;
  /** 停采集与上报，队列保留。 */
  stop(): Promise<void>;
  addGeofence(g: Geofence): Promise<void>;
  removeGeofence(id: string): Promise<void>;
  /** 手动触发上报；force=true 跳过补传 WiFi/充电准入。 */
  flush(
    channel?: 'realtime' | 'backfill',
    opts?: { force?: boolean }
  ): Promise<void>;
  /** 清未上报点，返回清除行数。 */
  purgePending(): Promise<number>;
  /** 清全部本地点（含 SENT 历史），返回清除行数。 */
  purgeAll(): Promise<number>;
  getDiagnostics(): Promise<Diagnostics>;
  /** 订阅事件；token-request 为桥内部事件，由门面消费，不透出宿主。 */
  on(
    event: FlowTraceEventType,
    listener: (e: FlowTraceEvent) => void
  ): () => void;
  readonly inspect: TraceInspector;
}

/** 坐标量化精度（02 §2：×1e7 整数）。 */
const QUANT_SCALE = 1e7;
/** inspect 分页默认/上限（与 KMP TraceInspector 常量一致，§2.3）。 */
const DEFAULT_LIMIT = 200;
const MAX_LIMIT = 1000;

const parseNullable = <T>(raw: string): T | undefined =>
  raw === 'null' ? undefined : (JSON.parse(raw) as T);

class FlowTraceImpl implements FlowTrace {
  private readonly ready: Promise<void>;
  private readonly tokenProvider: () => string | Promise<string>;
  private readonly eventSub: { remove: () => void };
  private readonly listeners = new Set<{
    event: FlowTraceEventType;
    fn: (e: FlowTraceEvent) => void;
  }>();

  readonly inspect: TraceInspector = {
    queryPoints: (filter) => this.queryPoints(filter),
    getPoint: (id) => this.getPoint(id),
    getBatch: (id) => this.getBatch(id),
    getQueueStats: () => this.getQueueStats(),
  };

  constructor(config: FlowTraceConfig) {
    const { tokenProvider, ...nativeConfig } = config;
    this.tokenProvider = tokenProvider;
    this.ready = Flowtrace.initialize(JSON.stringify(nativeConfig));
    // codegen EventEmitter 运行时形态：(handler) => EventSubscription（非 .addListener 对象）
    this.eventSub = Flowtrace.onEvent(this.handleEvent);
  }

  private handleEvent = (p: FlowtraceEventPayload): void => {
    let data: Record<string, unknown>;
    try {
      data = JSON.parse(p.payload) as Record<string, unknown>;
    } catch {
      return;
    }
    if (p.type === 'token-request') {
      // §2.5：桥内部事件，JS 门面消费后经 resolveToken 回应，不透出宿主
      this.handleTokenRequest(String(data.requestId ?? ''));
      return;
    }
    const e = { ...data, type: p.type } as FlowTraceEvent;
    for (const l of this.listeners) {
      if (l.event === p.type) l.fn(e);
    }
  };

  private async handleTokenRequest(requestId: string): Promise<void> {
    try {
      const token = await this.tokenProvider();
      Flowtrace.resolveToken(requestId, token);
    } catch {
      // provider 失败/挂起：不带 token 回应，原生侧按上报失败进退避（15s 超时兜底）
      Flowtrace.resolveToken(requestId, undefined);
    }
  }

  private ensure(): Promise<void> {
    return this.ready;
  }

  private queryPoints = async (
    filter: PointQueryFilter = {}
  ): Promise<PointPageResult> => {
    await this.ensure();
    const limit = Math.min(
      Math.max(1, filter.limit ?? DEFAULT_LIMIT),
      MAX_LIMIT
    );
    const raw = await Flowtrace.inspectQueryPoints(
      JSON.stringify({ ...filter, limit })
    );
    return JSON.parse(raw) as PointPageResult;
  };

  private getPoint = async (id: string): Promise<LocalPointRow | undefined> => {
    await this.ensure();
    return parseNullable<LocalPointRow>(await Flowtrace.getPoint(id));
  };

  private getBatch = async (id: string): Promise<LocalBatchRow | undefined> => {
    await this.ensure();
    return parseNullable<LocalBatchRow>(await Flowtrace.getBatch(id));
  };

  private getQueueStats = async (): Promise<QueueStats> => {
    await this.ensure();
    return JSON.parse(await Flowtrace.getQueueStats()) as QueueStats;
  };

  async start(opts?: { sessionId?: string; taskId?: string }): Promise<void> {
    await this.ensure();
    await Flowtrace.start(opts?.sessionId, opts?.taskId);
  }

  async stop(): Promise<void> {
    await this.ensure();
    await Flowtrace.stop();
  }

  async addGeofence(g: Geofence): Promise<void> {
    await this.ensure();
    await Flowtrace.addGeofence(
      JSON.stringify({
        id: g.id,
        latQ: Math.round(g.lat * QUANT_SCALE),
        lngQ: Math.round(g.lng * QUANT_SCALE),
        radiusM: g.radiusM,
      })
    );
  }

  async removeGeofence(id: string): Promise<void> {
    await this.ensure();
    await Flowtrace.removeGeofence(id);
  }

  async flush(
    channel?: 'realtime' | 'backfill',
    opts?: { force?: boolean }
  ): Promise<void> {
    await this.ensure();
    await Flowtrace.flush(channel, opts?.force ?? false);
  }

  async purgePending(): Promise<number> {
    await this.ensure();
    return Flowtrace.purgePending();
  }

  async purgeAll(): Promise<number> {
    await this.ensure();
    return Flowtrace.purgeAll();
  }

  async getDiagnostics(): Promise<Diagnostics> {
    await this.ensure();
    return JSON.parse(await Flowtrace.getDiagnostics()) as Diagnostics;
  }

  on(
    event: FlowTraceEventType,
    listener: (e: FlowTraceEvent) => void
  ): () => void {
    const entry = { event, fn: listener };
    this.listeners.add(entry);
    return () => {
      this.listeners.delete(entry);
    };
  }

  /** 退订桥事件（重建 client 时旧门面调用；原生 initialize 已停旧 client）。 */
  dispose(): void {
    this.eventSub.remove();
    this.listeners.clear();
  }
}

let active: FlowTraceImpl | null = null;

/**
 * 创建 FlowTrace 实例（进程内单例语义：重复调用 → 停旧 client 按新配置重建）。
 * tokenProvider 不序列化；其余字段原样过桥，缺省由 KMP 兜底。
 */
export function createFlowTrace(config: FlowTraceConfig): FlowTrace {
  active?.dispose();
  active = new FlowTraceImpl(config);
  return active;
}
