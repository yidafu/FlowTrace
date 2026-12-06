#import <Foundation/Foundation.h>
#import <React/RCTBridgeModule.h>

NS_ASSUME_NONNULL_BEGIN

/**
 * 事件下沉协议：TurboModule 实现 emitOnEvent:（codegen 基类提供），
 * 引擎经此把 FlowtraceKit 事件转成 {type, payload} 字典发给 JS。
 */
@protocol FlowtraceEventSink <NSObject>
- (void)emitOnEvent:(NSDictionary *)value;
@end

/**
 * 引擎单例（05 §1.2 / §10.6）：TurboModule 与宿主 AppDelegate 共用。
 * BGTask 注册有 didFinishLaunching 时序硬约束——宿主必须：
 *
 *   #import <Flowtrace/FlowtraceBootstrap.h>
 *   - (BOOL)application:didFinishLaunchingWithOptions: {
 *       [[FlowtraceBootstrap shared] registerBackgroundTasks];          // 尽早
 *       [[FlowtraceBootstrap shared] handleLaunchOptions:launchOptions]; // 围栏冷启动交付
 *   }
 *
 * client 由 JS 侧 initialize 异步建立后填充；BGTask 处理器容忍 client 缺位（空转完成）。
 */
@interface FlowtraceBootstrap : NSObject

+ (instancetype)shared;

/** 事件下沉目标（TurboModule initialize 时挂上）。 */
@property (nonatomic, weak, nullable) id<FlowtraceEventSink> eventSink;

/** BGTask 是否已注册（iosRegisterBackgroundTasks 桥方法回读）。 */
@property (nonatomic, readonly) BOOL bgRegistered;

// ===== 宿主 AppDelegate 直调（时序硬约束，JS 侧调用已过晚）=====

/// 注册 BGAppRefreshTask（机会性实时补投）与 BGProcessingTask（WiFi+充电补传，每任务 ≤2 批）
- (BOOL)registerBackgroundTasks;

/// 围栏冷启动交付：返回是否 location 触发拉起（区域事件由 CLLocationManager 自动重投）
- (BOOL)handleLaunchOptions:(nullable NSDictionary *)launchOptions;

// ===== 控制面（TurboModule 转发进来）=====

- (void)initialize:(NSString *)configJson
           resolve:(RCTPromiseResolveBlock)resolve
            reject:(RCTPromiseRejectBlock)reject;
- (void)start:(nullable NSString *)sessionId
       taskId:(nullable NSString *)taskId
      resolve:(RCTPromiseResolveBlock)resolve
       reject:(RCTPromiseRejectBlock)reject;
- (void)stopWithResolve:(RCTPromiseResolveBlock)resolve
                 reject:(RCTPromiseRejectBlock)reject;
- (void)addGeofence:(NSString *)json
            resolve:(RCTPromiseResolveBlock)resolve
             reject:(RCTPromiseRejectBlock)reject;
- (void)removeGeofence:(NSString *)fenceId
               resolve:(RCTPromiseResolveBlock)resolve
                reject:(RCTPromiseRejectBlock)reject;
- (void)flush:(nullable NSString *)channel
        force:(BOOL)force
      resolve:(RCTPromiseResolveBlock)resolve
       reject:(RCTPromiseRejectBlock)reject;
- (void)purgePending:(RCTPromiseResolveBlock)resolve
              reject:(RCTPromiseRejectBlock)reject;
- (void)purgeAll:(RCTPromiseResolveBlock)resolve
          reject:(RCTPromiseRejectBlock)reject;

// ===== 只读诊断查询（管理面例外，结果为 JSON 字符串；"null" 字面量 = 无此行）=====

- (void)getDiagnostics:(RCTPromiseResolveBlock)resolve
                reject:(RCTPromiseRejectBlock)reject;
- (void)inspectQueryPoints:(NSString *)filterJson
                   resolve:(RCTPromiseResolveBlock)resolve
                    reject:(RCTPromiseRejectBlock)reject;
- (void)getPoint:(NSString *)pointId
          resolve:(RCTPromiseResolveBlock)resolve
           reject:(RCTPromiseRejectBlock)reject;
- (void)getBatch:(NSString *)batchId
          resolve:(RCTPromiseResolveBlock)resolve
           reject:(RCTPromiseRejectBlock)reject;
- (void)getQueueStats:(RCTPromiseResolveBlock)resolve
               reject:(RCTPromiseRejectBlock)reject;

// ===== token 桥回应（§2.5）：JS 门面消费 token-request 后调回 =====

- (void)resolveToken:(NSString *)requestId token:(nullable NSString *)token;

@end

NS_ASSUME_NONNULL_END
