/**
 * RN 0.88 的 react-native 包对 `./Libraries/*` 深导入不再提供 TS 类型（package.json exports
 * 里 `./Libraries/*` 的 types 为 null），但 TurboModule codegen 解析器仍按 `EventEmitter`
 * 标识符识别 spec 事件属性（官方 Flow 定义在 Libraries/Types/CodegenTypes.js）。
 * 这里补一个与官方定义同形的环境声明，仅供类型层使用。
 */
declare module 'react-native/Libraries/Types/CodegenTypes' {
  export type EventEmitter<T> = (
    handler: (event: T) => void | Promise<void>
  ) => { remove(): void };
}
