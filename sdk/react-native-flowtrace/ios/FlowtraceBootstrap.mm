#import "FlowtraceBootstrap.h"

#import <BackgroundTasks/BackgroundTasks.h>
#import <FlowtraceKit/FlowtraceKit.h>
#import <UIKit/UIKit.h>

NS_ASSUME_NONNULL_BEGIN

static NSString * const FTRefreshTaskId = @"dev.yidafu.flowtrace.refresh";
static NSString * const FTBackfillTaskId = @"dev.yidafu.flowtrace.backfill";
static NSString * const FTErrorDomain = @"Flowtrace";

#pragma mark - token 网关适配器（FlowtraceKitAuthTokenGateway 协议，suspend → completion handler 形态）

// 私有方法前置声明（FTTokenGateway 经引擎方法存取挂起表，不直碰私有 ivar）
@interface FlowtraceBootstrap ()
- (NSString *)nextRequestId;
- (void)storePendingToken:(void (^)(NSString *_Nullable, NSError *_Nullable))completionHandler
               requestId:(NSString *)requestId;
- (void)emitEventWithType:(NSString *)type payload:(NSDictionary *)payload;
@end

@interface FTTokenGateway : NSObject <FlowtraceKitAuthTokenGateway>
@property (nonatomic, weak) FlowtraceBootstrap *bootstrap;
@end

@implementation FTTokenGateway

- (void)tokenForceRefresh:(BOOL)forceRefresh
        completionHandler:(void (^)(NSString *_Nullable, NSError *_Nullable))completionHandler
{
  FlowtraceBootstrap *bs = self.bootstrap;
  if (!bs) {
    completionHandler(nil, [NSError errorWithDomain:FTErrorDomain
                                               code:-1
                                           userInfo:@{NSLocalizedDescriptionKey : @"引擎已释放"}]);
    return;
  }
  NSString *requestId = [bs nextRequestId];
  [bs storePendingToken:completionHandler requestId:requestId];
  // token-request 桥事件（§2.5）：JS 门面消费后经 resolveToken:token: 回应
  [bs emitEventWithType:@"token-request" payload:@{@"requestId" : requestId}];
}

@end

#pragma mark - 引擎单例

@interface FlowtraceBootstrap ()
@property (nonatomic, strong, nullable) FlowtraceKitFlowtraceClient *client;
@property (nonatomic, strong, nullable) FlowtraceKitIosAppLifecycle *lifecycle;
@property (nonatomic, strong, nullable) id<FlowtraceKitKotlinAutoCloseable> eventClosable;
@property (nonatomic, strong)
    NSMutableDictionary<NSString *, void (^)(NSString *_Nullable, NSError *_Nullable)> *pendingTokens;
@property (nonatomic, assign) long long tokenSeq;
@end

@implementation FlowtraceBootstrap

+ (instancetype)shared
{
  static FlowtraceBootstrap *instance = nil;
  static dispatch_once_t once;
  dispatch_once(&once, ^{
    instance = [[FlowtraceBootstrap alloc] init];
  });
  return instance;
}

- (instancetype)init
{
  if ((self = [super init])) {
    _pendingTokens = [NSMutableDictionary dictionary];
    // 前后台 mark() 转发：K/N 侧 UIApplication 通知常量不可见（README 已知缺口），壳层兜底
    [[NSNotificationCenter defaultCenter] addObserver:self
                                             selector:@selector(appDidEnterBackground)
                                                 name:UIApplicationDidEnterBackgroundNotification
                                               object:nil];
    [[NSNotificationCenter defaultCenter] addObserver:self
                                             selector:@selector(appWillEnterForeground)
                                                 name:UIApplicationWillEnterForegroundNotification
                                               object:nil];
  }
  return self;
}

- (void)dealloc
{
  [[NSNotificationCenter defaultCenter] removeObserver:self];
}

#pragma mark - 生命周期转发（宿主 mark() 兜底）

- (void)appDidEnterBackground
{
  [self.lifecycle markState:FlowtraceKitAppState.background];
}

- (void)appWillEnterForeground
{
  [self.lifecycle markState:FlowtraceKitAppState.foreground];
}

#pragma mark - 控制面

- (void)initialize:(NSString *)configJson
           resolve:(RCTPromiseResolveBlock)resolve
            reject:(RCTPromiseRejectBlock)reject
{
  @try {
    [self rebuildWithConfigJson:configJson];
    resolve(nil);
  } @catch (NSException *exception) {
    reject(@"FLOWTRACE_INIT", exception.reason, nil);
  }
}

- (void)rebuildWithConfigJson:(NSString *)configJson
{
  [self.eventClosable close];
  self.eventClosable = nil;
  self.client = nil;
  self.lifecycle = nil;

  FlowtraceKitFlowtraceConfig *config = [FlowtraceKitFlowtraceConfig.companion fromJsonRaw:configJson];
  // 自建 lifecycle 并传给工厂持有：壳层靠通知 markState:（工厂缺省实例拿不到引用）
  FlowtraceKitIosAppLifecycle *lifecycle = [[FlowtraceKitIosAppLifecycle alloc] init];
  [lifecycle attach];
  self.lifecycle = lifecycle;

  FTTokenGateway *gateway = [[FTTokenGateway alloc] init];
  gateway.bootstrap = self;

  FlowtraceKitFlowtraceClient *client =
      [[FlowtraceKitFlowtraceClientFactory shared] createConfig:config
                                                    tokenGateway:gateway
                                                          engine:nil
                                                  geofenceSource:nil
                                                     motionSource:nil
                                                           queue:nil
                                                          dbName:@"flowtrace.db"
                                                       lifecycle:lifecycle];
  self.client = client;

  __weak FlowtraceBootstrap *weakSelf = self;
  self.eventClosable = [client onOnEvent:^(id<FlowtraceKitFlowtraceEvent> _Nonnull event) {
    [weakSelf forwardEvent:event];
  }];
}

- (void)start:(nullable NSString *)sessionId
       taskId:(nullable NSString *)taskId
      resolve:(RCTPromiseResolveBlock)resolve
       reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  FlowtraceKitFlowtraceClientStartOpts *opts =
      [[FlowtraceKitFlowtraceClientStartOpts alloc] initWithSessionId:sessionId taskId:taskId];
  [c startOpts:opts
      completionHandler:^(NSError *_Nullable err) {
        err ? reject(@"FLOWTRACE_ERROR", err.localizedDescription, err) : resolve(nil);
      }];
}

- (void)stopWithResolve:(RCTPromiseResolveBlock)resolve
                 reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  [c stopWithCompletionHandler:^(NSError *_Nullable err) {
    err ? reject(@"FLOWTRACE_ERROR", err.localizedDescription, err) : resolve(nil);
  }];
}

- (void)addGeofence:(NSString *)json
            resolve:(RCTPromiseResolveBlock)resolve
             reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  NSDictionary *obj = [self jsonObject:json];
  if (!obj) {
    reject(@"FLOWTRACE_BAD_ARG", @"入参须为 JSON 对象", nil);
    return;
  }
  NSString *fenceId = obj[@"id"];
  NSNumber *latQ = obj[@"latQ"];
  NSNumber *lngQ = obj[@"lngQ"];
  NSNumber *radiusM = obj[@"radiusM"];
  if (!fenceId || !latQ || !lngQ || !radiusM) {
    reject(@"FLOWTRACE_BAD_ARG", @"围栏须含 id/latQ/lngQ/radiusM", nil);
    return;
  }
  [c addGeofenceId:fenceId
               latQ:latQ.longLongValue
               lngQ:lngQ.longLongValue
            radiusM:radiusM.intValue
    completionHandler:^(FlowtraceKitGeofenceResult *_Nullable result, NSError *_Nullable err) {
      err ? reject(@"FLOWTRACE_ERROR", err.localizedDescription, err) : resolve(nil);
    }];
}

- (void)removeGeofence:(NSString *)fenceId
               resolve:(RCTPromiseResolveBlock)resolve
                reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  [c removeGeofenceId:fenceId
      completionHandler:^(NSError *_Nullable err) {
        err ? reject(@"FLOWTRACE_ERROR", err.localizedDescription, err) : resolve(nil);
      }];
}

- (void)flush:(nullable NSString *)channel
        force:(BOOL)force
      resolve:(RCTPromiseResolveBlock)resolve
       reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  [c flushChannel:channel ?: @"realtime"
              force:force
    completionHandler:^(NSError *_Nullable err) {
      err ? reject(@"FLOWTRACE_ERROR", err.localizedDescription, err) : resolve(nil);
    }];
}

- (void)purgePending:(RCTPromiseResolveBlock)resolve
              reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  [c purgePendingWithCompletionHandler:^(FlowtraceKitInt *_Nullable result, NSError *_Nullable err) {
    if (err) {
      reject(@"FLOWTRACE_ERROR", err.localizedDescription, err);
    } else {
      resolve(@(result.intValue)); // FlowtraceKitInt 继承 NSNumber
    }
  }];
}

- (void)purgeAll:(RCTPromiseResolveBlock)resolve
          reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  [c purgeAllWithCompletionHandler:^(FlowtraceKitInt *_Nullable result, NSError *_Nullable err) {
    if (err) {
      reject(@"FLOWTRACE_ERROR", err.localizedDescription, err);
    } else {
      resolve(@(result.intValue));
    }
  }];
}

#pragma mark - 只读诊断查询（JSON 助手在 KMP 侧，见 InspectJson.kt）

- (void)getDiagnostics:(RCTPromiseResolveBlock)resolve
                reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  [c getDiagnosticsWithCompletionHandler:^(FlowtraceKitDiagnostics *_Nullable diag, NSError *_Nullable err) {
    if (err) {
      reject(@"FLOWTRACE_ERROR", err.localizedDescription, err);
    } else {
      resolve([diag toJson]);
    }
  }];
}

- (void)inspectQueryPoints:(NSString *)filterJson
                   resolve:(RCTPromiseResolveBlock)resolve
                    reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  FlowtraceKitPointQueryFilter *filter =
      [[FlowtraceKitPointQueryFilter companion] fromJsonRaw:filterJson];
  [c.inspect queryPointsFilter:filter
             completionHandler:^(FlowtraceKitPointPageResult *_Nullable result, NSError *_Nullable err) {
               if (err) {
                 reject(@"FLOWTRACE_ERROR", err.localizedDescription, err);
               } else {
                 resolve([result toJson]);
               }
             }];
}

- (void)getPoint:(NSString *)pointId
          resolve:(RCTPromiseResolveBlock)resolve
           reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  [c.inspect getPointId:pointId
      completionHandler:^(FlowtraceKitLocalPointRow *_Nullable row, NSError *_Nullable err) {
        if (err) {
          reject(@"FLOWTRACE_ERROR", err.localizedDescription, err);
        } else {
          resolve(row ? [row toJson] : @"null"); // "null" 字面量 = 无此行
        }
      }];
}

- (void)getBatch:(NSString *)batchId
          resolve:(RCTPromiseResolveBlock)resolve
           reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  [c.inspect getBatchBatchId:batchId
      completionHandler:^(FlowtraceKitLocalBatchRow *_Nullable row, NSError *_Nullable err) {
        if (err) {
          reject(@"FLOWTRACE_ERROR", err.localizedDescription, err);
        } else {
          resolve(row ? [row toJson] : @"null");
        }
      }];
}

- (void)getQueueStats:(RCTPromiseResolveBlock)resolve
               reject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = [self requireClientReject:reject];
  if (!c) return;
  [c.inspect getQueueStatsWithCompletionHandler:^(FlowtraceKitQueueStats *_Nullable stats,
                                                  NSError *_Nullable err) {
    if (err) {
      reject(@"FLOWTRACE_ERROR", err.localizedDescription, err);
    } else {
      resolve([stats toJson]);
    }
  }];
}

#pragma mark - token 挂起表（FTTokenGateway 经此存取，不直碰私有 ivar）

- (NSString *)nextRequestId
{
  return [NSString stringWithFormat:@"%lld", ++_tokenSeq];
}

- (void)storePendingToken:(void (^)(NSString *_Nullable, NSError *_Nullable))completionHandler
                requestId:(NSString *)requestId
{
  _pendingTokens[requestId] = completionHandler;
}

#pragma mark - token 桥回应（§2.5）

- (void)resolveToken:(NSString *)requestId token:(nullable NSString *)token
{
  void (^completion)(NSString *_Nullable, NSError *_Nullable) = self.pendingTokens[requestId];
  [self.pendingTokens removeObjectForKey:requestId];
  if (!completion) return;
  if (token) {
    completion(token, nil);
  } else {
    // provider 失败：按网关异常处理 → KMP 侧记上报失败进退避
    completion(nil, [NSError errorWithDomain:FTErrorDomain
                                         code:-2
                                     userInfo:@{NSLocalizedDescriptionKey : @"token provider 失败"}]);
  }
}

#pragma mark - iOS 宿主桥（BGTask + 围栏冷启动）

- (BOOL)registerBackgroundTasks
{
  if (_bgRegistered) return YES;
  BGTaskScheduler *scheduler = [BGTaskScheduler sharedScheduler];
  __weak FlowtraceBootstrap *weakSelf = self;
  BOOL okRefresh = [scheduler registerForTaskWithIdentifier:FTRefreshTaskId
                                                 usingQueue:dispatch_get_main_queue()
                                              launchHandler:^(BGTask *task) {
                                                [weakSelf runRefreshTask:task];
                                              }];
  BOOL okBackfill = [scheduler registerForTaskWithIdentifier:FTBackfillTaskId
                                                  usingQueue:dispatch_get_main_queue()
                                               launchHandler:^(BGTask *task) {
                                                 [weakSelf runBackfillTask:task];
                                               }];
  _bgRegistered = okRefresh && okBackfill;
  if (!_bgRegistered) {
    [self emitEventWithType:@"error"
                    payload:@{@"code" : @"BGTASK_REGISTER",
                              @"message" : @"BGTask 注册失败，后台补传不可用",
                              @"fatal" : @NO}];
  } else {
    [self submitNext];
  }
  return _bgRegistered;
}

- (BOOL)handleLaunchOptions:(nullable NSDictionary *)launchOptions
{
  if (launchOptions == nil) return NO;
  return launchOptions[UIApplicationLaunchOptionsLocationKey] != nil;
}

#pragma mark - BGTask 处理（client 缺位空转完成）

- (void)runRefreshTask:(BGTask *)task
{
  FlowtraceKitFlowtraceClient *c = self.client;
  if (!c) {
    [task setTaskCompletedWithSuccess:NO];
    [self submitNext];
    return;
  }
  [c flushChannel:@"realtime"
              force:NO
    completionHandler:^(NSError *_Nullable err) {
      dispatch_async(dispatch_get_main_queue(), ^{
        [task setTaskCompletedWithSuccess:(err == nil)];
        [[FlowtraceBootstrap shared] submitNext];
      });
    }];
}

- (void)runBackfillTask:(BGTask *)task
{
  FlowtraceKitFlowtraceClient *c = self.client;
  if (!c) {
    [task setTaskCompletedWithSuccess:NO];
    [self submitNext];
    return;
  }
  [c runBackfillRoundMaxBatches:2 // 每任务 ≤2 批（05 §10.6）
                          force:NO
              completionHandler:^(NSError *_Nullable err) {
                dispatch_async(dispatch_get_main_queue(), ^{
                  [task setTaskCompletedWithSuccess:(err == nil)];
                  [[FlowtraceBootstrap shared] submitNext];
                });
              }];
}

- (void)submitNext
{
  if (!_bgRegistered) return;
  BGTaskScheduler *scheduler = [BGTaskScheduler sharedScheduler];
  BGAppRefreshTaskRequest *refresh = [[BGAppRefreshTaskRequest alloc] initWithIdentifier:FTRefreshTaskId];
  [scheduler submitTaskRequest:refresh error:nil];
  BGProcessingTaskRequest *backfill = [[BGProcessingTaskRequest alloc] initWithIdentifier:FTBackfillTaskId];
  backfill.requiresNetworkConnectivity = YES;
  backfill.requiresExternalPower = YES;
  backfill.earliestBeginDate = [NSDate dateWithTimeIntervalSinceNow:4 * 3600];
  [scheduler submitTaskRequest:backfill error:nil];
}

#pragma mark - 事件转发（7 变体 → {type, payload}）

- (void)forwardEvent:(id<FlowtraceKitFlowtraceEvent>)event
{
  NSString *type = nil;
  NSDictionary *payload = nil;
  // K/N 协议类型不带 NSObject 头，isKindOfClass: 走 id 消息
  id obj = event;

  if ([obj isKindOfClass:[FlowtraceKitFlowtraceEventStatus class]]) {
    FlowtraceKitFlowtraceEventStatus *e = (FlowtraceKitFlowtraceEventStatus *)event;
    type = @"status";
    payload = @{@"started" : @(e.started), @"authorization" : e.authorization};
  } else if ([obj isKindOfClass:[FlowtraceKitFlowtraceEventQueueDepth class]]) {
    FlowtraceKitFlowtraceEventQueueDepth *e = (FlowtraceKitFlowtraceEventQueueDepth *)event;
    type = @"queue-depth";
    payload = @{@"depth" : @(e.depth),
                @"oldestPendingMs" : e.oldestPendingMs ? @(e.oldestPendingMs.longLongValue) : [NSNull null]};
  } else if ([obj isKindOfClass:[FlowtraceKitFlowtraceEventUpload class]]) {
    FlowtraceKitFlowtraceEventUpload *e = (FlowtraceKitFlowtraceEventUpload *)event;
    NSMutableDictionary *p = [@{
      @"channel" : e.channel,
      @"ok" : @(e.ok),
      @"points" : @(e.points),
      @"attempts" : @(e.attempts),
    } mutableCopy];
    if (e.nextIntervalSec) p[@"nextIntervalSec"] = @(e.nextIntervalSec.intValue);
    type = @"upload";
    payload = p;
  } else if ([obj isKindOfClass:[FlowtraceKitFlowtraceEventMode class]]) {
    FlowtraceKitFlowtraceEventMode *e = (FlowtraceKitFlowtraceEventMode *)event;
    type = @"mode";
    payload = @{@"mode" : e.mode, @"reason" : e.reason};
  } else if ([obj isKindOfClass:[FlowtraceKitFlowtraceEventGeofence class]]) {
    FlowtraceKitFlowtraceEventGeofence *e = (FlowtraceKitFlowtraceEventGeofence *)event;
    // 属性名 `id` 是 ObjC 关键字，走 KVC 取值
    NSString *fenceId = [e valueForKey:@"id"];
    type = @"geofence";
    payload = @{@"id" : fenceId, @"event" : e.event, @"tsMs" : @(e.tsMs)};
  } else if ([obj isKindOfClass:[FlowtraceKitFlowtraceEventError class]]) {
    FlowtraceKitFlowtraceEventError *e = (FlowtraceKitFlowtraceEventError *)event;
    type = @"error";
    payload = @{@"code" : e.code, @"message" : e.message, @"fatal" : @(e.fatal)};
  } else if ([obj isKindOfClass:[FlowtraceKitFlowtraceEventTokenRequest class]]) {
    FlowtraceKitFlowtraceEventTokenRequest *e = (FlowtraceKitFlowtraceEventTokenRequest *)event;
    type = @"token-request";
    payload = @{@"requestId" : e.requestId};
  }

  if (type == nil) return;
  [self.eventSink emitOnEvent:@{@"type" : type, @"payload" : [self jsonString:payload]}];
}

- (void)emitEventWithType:(NSString *)type payload:(NSDictionary *)payload
{
  [self.eventSink emitOnEvent:@{@"type" : type, @"payload" : [self jsonString:payload]}];
}

#pragma mark - 工具

- (nullable FlowtraceKitFlowtraceClient *)requireClientReject:(RCTPromiseRejectBlock)reject
{
  FlowtraceKitFlowtraceClient *c = self.client;
  if (!c) reject(@"FLOWTRACE_NOT_INIT", @"尚未 initialize", nil);
  return c;
}

- (nullable NSDictionary *)jsonObject:(NSString *)raw
{
  NSData *data = [raw dataUsingEncoding:NSUTF8StringEncoding];
  if (!data) return nil;
  id obj = [NSJSONSerialization JSONObjectWithData:data options:0 error:nil];
  return [obj isKindOfClass:[NSDictionary class]] ? obj : nil;
}

- (NSString *)jsonString:(NSDictionary *)value
{
  if (![NSJSONSerialization isValidJSONObject:value]) return @"{}";
  NSData *data = [NSJSONSerialization dataWithJSONObject:value options:0 error:nil];
  return [[NSString alloc] initWithData:data encoding:NSUTF8StringEncoding];
}

@end

NS_ASSUME_NONNULL_END
