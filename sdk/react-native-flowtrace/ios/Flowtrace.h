#import <FlowtraceSpec/FlowtraceSpec.h>

#import "FlowtraceBootstrap.h"

/**
 * Flowtrace turbo-module（05 §2.4，决策 D21 桥最小面）：纯转发壳——控制面/事件/只读查询
 * 转发到 FlowtraceKit（KMP core），轨迹点流与批字节不过桥。
 * 继承 codegen 基类获得 emitOnEvent: 回调机制（模板的 NSObject + 协议式无法发事件）；
 * 实现 FlowtraceEventSink 供引擎单例把事件转成 {type, payload} 字典下发 JS。
 */
@interface Flowtrace : NativeFlowtraceSpecBase <NativeFlowtraceSpec, FlowtraceEventSink>

@end
