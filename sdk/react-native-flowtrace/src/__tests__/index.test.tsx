import { beforeEach, describe, expect, it, jest } from '@jest/globals';
import Flowtrace from '../NativeFlowtrace';
import {
  createFlowTrace,
  type FlowTraceConfig,
  type FlowTraceEvent,
} from '../index';

/**
 * 门面单测（05 §2.1/§2.5）：config 序列化剥离 tokenProvider、坐标量化、事件过滤分发、
 * token 桥成功/失败路径、inspect 参数钳制与 "null" 解析。原生桥整体 mock。
 */

jest.mock('../NativeFlowtrace', () => {
  const NativeStub = {
    initialize: jest.fn(async () => {}),
    start: jest.fn(async () => {}),
    stop: jest.fn(async () => {}),
    addGeofence: jest.fn(async () => {}),
    removeGeofence: jest.fn(async () => {}),
    flush: jest.fn(async () => {}),
    purgePending: jest.fn(async () => 3),
    purgeAll: jest.fn(async () => 9),
    getDiagnostics: jest.fn(async () =>
      JSON.stringify({
        started: true,
        mode: 'walk',
        nextIntervalSec: 30,
        queue: {
          inbox: 1,
          pending: 2,
          inflight: 0,
          sent: 5,
          oldestPendingMs: 1000,
          dbBytes: 20480,
          mode: 'walk',
          nextIntervalSec: 30,
          lastSuccessAtMs: null,
          lastError: null,
        },
        uploadTotal: 10,
        uploadOk: 9,
        uploadSuccessRate: 0.9,
        bytesSent: 1234,
        attemptsHistogram: { '0': 9, '2': 1 },
        lastError: null,
      })
    ),
    inspectQueryPoints: jest.fn(async () =>
      JSON.stringify({
        rows: [
          {
            id: 'p1',
            sessionId: 's1',
            taskId: null,
            tsMs: 1735689600000,
            latE7: 399087000,
            lngE7: 1163975000,
            accuracyCm: 1200,
            speedMps: 1.2,
            bearingDeg: null,
            altitudeCm: null,
            source: 1,
            flags: 0,
            status: 'PENDING',
            batchId: null,
            batchIdx: null,
            sentAtMs: null,
          },
        ],
        nextCursor: null,
      })
    ),
    getPoint: jest.fn(async () => 'null'),
    getBatch: jest.fn(async () => 'null'),
    getQueueStats: jest.fn(async () =>
      JSON.stringify({
        inbox: 0,
        pending: 0,
        inflight: 0,
        sent: 0,
        dbBytes: 0,
        mode: 'still',
      })
    ),
    resolveToken: jest.fn(),
    iosRegisterBackgroundTasks: jest.fn(async () => false),
    iosHandleLaunchOptions: jest.fn(async () => false),
    // codegen EventEmitter：函数形态 (handler) => EventSubscription
    onEvent: jest.fn(() => ({ remove: jest.fn() })),
  };
  return { __esModule: true, default: NativeStub };
});

const base: FlowTraceConfig = {
  endpoint: 'https://api.example.com',
  tokenProvider: async () => 'tok-1',
  deviceId: 'device-1',
  userId: 'user-1',
};

type AnyMock = { mock: { calls: unknown[][]; results: { value: unknown }[] } };
const asMock = (fn: unknown): AnyMock => fn as AnyMock;

/** 取最近一次注册的桥事件监听器。 */
const eventListener = (): ((p: { type: string; payload: string }) => void) => {
  const calls = asMock(Flowtrace.onEvent).mock.calls;
  const last = calls.at(-1);
  if (!last) throw new Error('桥事件监听器未注册');
  return last[0] as (p: { type: string; payload: string }) => void;
};

const singleCall = (fn: unknown, label: string): unknown => {
  const calls = asMock(fn).mock.calls;
  const first = calls[0];
  if (!first) throw new Error(`${label} 未被调用`);
  return first[0];
};

const flushMicrotasks = (): Promise<void> =>
  new Promise<void>((resolve) => setTimeout(resolve, 0));

beforeEach(() => {
  jest.clearAllMocks(); // 清调用记录但保留实现
});

describe('config 序列化', () => {
  it('initialize 的 configJson 剥离 tokenProvider、字段原样透传', async () => {
    createFlowTrace({ ...base, purgeOnRevoke: false });
    await flushMicrotasks();
    const raw = singleCall(Flowtrace.initialize, 'initialize') as string;
    expect(JSON.parse(raw)).toEqual({
      endpoint: 'https://api.example.com',
      deviceId: 'device-1',
      userId: 'user-1',
      purgeOnRevoke: false,
    });
    expect(Object.keys(JSON.parse(raw))).not.toContain('tokenProvider');
  });

  it('start 透传 sessionId/taskId', async () => {
    const ft = createFlowTrace(base);
    await ft.start({ sessionId: 's1', taskId: 't1' });
    expect(Flowtrace.start).toHaveBeenCalledWith('s1', 't1');
  });
});

describe('addGeofence 坐标量化', () => {
  it('度坐标 ×1e7 量化后过桥（02 §2）', async () => {
    const ft = createFlowTrace(base);
    await ft.addGeofence({
      id: 'poi-1',
      lat: 39.9087,
      lng: 116.3975,
      radiusM: 300,
    });
    const parsed = JSON.parse(
      singleCall(Flowtrace.addGeofence, 'addGeofence') as string
    ) as Record<string, unknown>;
    expect(parsed).toEqual({
      id: 'poi-1',
      latQ: 399087000,
      lngQ: 1163975000,
      radiusM: 300,
    });
  });
});

describe('事件分发', () => {
  it('按类型过滤分发，token-request 不透出宿主', async () => {
    const ft = createFlowTrace(base);
    await flushMicrotasks();
    const uploads: FlowTraceEvent[] = [];
    const errors: FlowTraceEvent[] = [];
    ft.on('upload', (e) => uploads.push(e));
    ft.on('error', (e) => errors.push(e));
    const emit = eventListener();
    emit({
      type: 'upload',
      payload: JSON.stringify({
        channel: 'realtime',
        ok: true,
        points: 20,
        attempts: 1,
        nextIntervalSec: 30,
      }),
    });
    emit({
      type: 'error',
      payload: JSON.stringify({ code: 'E1', message: 'boom', fatal: false }),
    });
    emit({
      type: 'token-request',
      payload: JSON.stringify({ requestId: 'r0' }),
    });
    expect(uploads).toEqual([
      {
        type: 'upload',
        channel: 'realtime',
        ok: true,
        points: 20,
        attempts: 1,
        nextIntervalSec: 30,
      },
    ]);
    expect(errors).toEqual([
      { type: 'error', code: 'E1', message: 'boom', fatal: false },
    ]);
  });

  it('on 返回退订函数', async () => {
    const ft = createFlowTrace(base);
    await flushMicrotasks();
    const seen: FlowTraceEvent[] = [];
    const off = ft.on('mode', (e) => seen.push(e));
    off();
    eventListener()({
      type: 'mode',
      payload: JSON.stringify({ mode: 'walk', reason: 'motion' }),
    });
    expect(seen).toEqual([]);
  });
});

describe('token 桥（§2.5）', () => {
  it('provider 成功 → resolveToken 携 token 回应', async () => {
    createFlowTrace(base);
    await flushMicrotasks();
    eventListener()({
      type: 'token-request',
      payload: JSON.stringify({ requestId: 'r1' }),
    });
    await flushMicrotasks();
    expect(Flowtrace.resolveToken).toHaveBeenCalledWith('r1', 'tok-1');
  });

  it('provider 失败 → resolveToken 不带 token（原生按上报失败进退避）', async () => {
    createFlowTrace({
      ...base,
      tokenProvider: () => Promise.reject(new Error('boom')),
    });
    await flushMicrotasks();
    eventListener()({
      type: 'token-request',
      payload: JSON.stringify({ requestId: 'r2' }),
    });
    await flushMicrotasks();
    expect(Flowtrace.resolveToken).toHaveBeenCalledWith('r2', undefined);
  });
});

describe('inspect 只读查询（§2.3）', () => {
  it('limit 默认 200、钳制上限 1000、下限 1', async () => {
    const ft = createFlowTrace(base);
    await ft.inspect.queryPoints();
    await ft.inspect.queryPoints({ limit: 5000 });
    await ft.inspect.queryPoints({ limit: 0 });
    const calls = asMock(Flowtrace.inspectQueryPoints).mock.calls;
    expect(JSON.parse(String(calls[0]?.[0]))).toMatchObject({ limit: 200 });
    expect(JSON.parse(String(calls[1]?.[0]))).toMatchObject({ limit: 1000 });
    expect(JSON.parse(String(calls[2]?.[0]))).toMatchObject({ limit: 1 });
  });

  it('getPoint 对 "null" 字面量返回 undefined', async () => {
    const ft = createFlowTrace(base);
    await expect(ft.inspect.getPoint('nope')).resolves.toBeUndefined();
    expect(Flowtrace.getPoint).toHaveBeenCalledWith('nope');
  });

  it('getDiagnostics 解析为对象（attemptsHistogram 键为字符串）', async () => {
    const ft = createFlowTrace(base);
    const diag = await ft.getDiagnostics();
    expect(diag.mode).toBe('walk');
    expect(diag.uploadSuccessRate).toBe(0.9);
    expect(diag.attemptsHistogram['0']).toBe(9);
    expect(diag.queue.inbox).toBe(1);
  });
});

describe('单例重建', () => {
  it('重复 createFlowTrace 退订旧桥事件订阅', async () => {
    const onEventMock = asMock(Flowtrace.onEvent);
    createFlowTrace(base);
    createFlowTrace(base);
    expect(onEventMock.mock.calls.length).toBe(2);
    const firstSub = onEventMock.mock.results[0]?.value as { remove: unknown };
    expect(firstSub.remove).toHaveBeenCalled();
  });
});
