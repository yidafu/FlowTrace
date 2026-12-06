#import "Flowtrace.h"

#import "FlowtraceBootstrap.h"

/**
 * TurboModule 转发层（05 §2.4 桥面方法表）：全部方法委托 FlowtraceBootstrap 单例引擎；
 * selector 形状由 codegen 生成（methodName:参数…resolve:reject:，无 With 前缀）。
 */
@implementation Flowtrace

#pragma mark - 控制面

- (void)initialize:(NSString *)configJson
           resolve:(RCTPromiseResolveBlock)resolve
            reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] setEventSink:self];
  [[FlowtraceBootstrap shared] initialize:configJson resolve:resolve reject:reject];
}

- (void)start:(NSString *)sessionId
       taskId:(NSString *)taskId
      resolve:(RCTPromiseResolveBlock)resolve
       reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] start:sessionId taskId:taskId resolve:resolve reject:reject];
}

- (void)stop:(RCTPromiseResolveBlock)resolve
      reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] stopWithResolve:resolve reject:reject];
}

- (void)addGeofence:(NSString *)json
            resolve:(RCTPromiseResolveBlock)resolve
             reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] addGeofence:json resolve:resolve reject:reject];
}

- (void)removeGeofence:(NSString *)fenceId
               resolve:(RCTPromiseResolveBlock)resolve
                reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] removeGeofence:fenceId resolve:resolve reject:reject];
}

- (void)flush:(NSString *)channel
        force:(NSNumber *)force
      resolve:(RCTPromiseResolveBlock)resolve
       reject:(RCTPromiseRejectBlock)reject
{
  // codegen 把可选布尔装箱为 NSNumber
  [[FlowtraceBootstrap shared] flush:channel force:(force.boolValue) resolve:resolve reject:reject];
}

- (void)purgePending:(RCTPromiseResolveBlock)resolve
              reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] purgePending:resolve reject:reject];
}

- (void)purgeAll:(RCTPromiseResolveBlock)resolve
          reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] purgeAll:resolve reject:reject];
}

#pragma mark - 只读诊断查询

- (void)getDiagnostics:(RCTPromiseResolveBlock)resolve
                reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] getDiagnostics:resolve reject:reject];
}

- (void)inspectQueryPoints:(NSString *)filterJson
                   resolve:(RCTPromiseResolveBlock)resolve
                    reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] inspectQueryPoints:filterJson resolve:resolve reject:reject];
}

- (void)getPoint:(NSString *)pointId
          resolve:(RCTPromiseResolveBlock)resolve
           reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] getPoint:pointId resolve:resolve reject:reject];
}

- (void)getBatch:(NSString *)batchId
          resolve:(RCTPromiseResolveBlock)resolve
           reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] getBatch:batchId resolve:resolve reject:reject];
}

- (void)getQueueStats:(RCTPromiseResolveBlock)resolve
               reject:(RCTPromiseRejectBlock)reject
{
  [[FlowtraceBootstrap shared] getQueueStats:resolve reject:reject];
}

#pragma mark - token 桥回应（§2.5）

- (void)resolveToken:(NSString *)requestId
               token:(NSString *)token
{
  [[FlowtraceBootstrap shared] resolveToken:requestId token:token];
}

#pragma mark - 仅 iOS 的宿主桥

- (void)iosRegisterBackgroundTasks:(RCTPromiseResolveBlock)resolve
                            reject:(RCTPromiseRejectBlock)reject
{
  // 时序硬约束：宿主 AppDelegate 须经 FlowtraceBootstrap 在 didFinishLaunching 内注册；
  // JS 侧调用发生在 didFinishLaunching 之后，此处仅回读注册结果
  resolve(@([[FlowtraceBootstrap shared] bgRegistered]));
}

- (void)iosHandleLaunchOptions:(NSString *)json
                        resolve:(RCTPromiseResolveBlock)resolve
                         reject:(RCTPromiseRejectBlock)reject
{
  // launchOptions 由 AppDelegate 经 handleLaunchOptions: 直接转发（更早且拿得到原始字典）；
  // JS 侧调用时机拿不到 launchOptions，恒为 NO
  resolve(@NO);
}

#pragma mark - TurboModule 装配

- (std::shared_ptr<facebook::react::TurboModule>)getTurboModule:
    (const facebook::react::ObjCTurboModule::InitParams &)params
{
  return std::make_shared<facebook::react::NativeFlowtraceSpecJSI>(params);
}

+ (NSString *)moduleName
{
  return @"Flowtrace";
}

@end
