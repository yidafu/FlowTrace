require "json"

package = JSON.parse(File.read(File.join(__dir__, "package.json")))

framework_path = "ios/Frameworks/FlowtraceKit.xcframework"

Pod::Spec.new do |s|
  s.name         = "Flowtrace"
  s.version      = package["version"]
  s.summary      = package["description"]
  s.homepage     = package["homepage"]
  s.license      = package["license"]
  s.authors      = package["author"]

  s.platforms    = { :ios => min_ios_version_supported }
  s.source       = { :git => "https://github.com/yidafu/FlowTrace.git", :tag => "v#{s.version}" }

  s.source_files = "ios/**/*.{h,m,mm,swift,cpp}"
  # Bootstrap 头公开给宿主 AppDelegate（BGTask didFinishLaunching 时序硬约束）；其余私有
  s.public_header_files = "ios/FlowtraceBootstrap.h"

  # KMP core 产物（05 §10.8）：static FlowtraceKit.xcframework，不引入 SPM。
  # 缺件时从 KMP 构建产出拷入（prepare_command 不隐式跑 gradle——DEVELOPER_DIR 等环境不可假设），
  # 两处皆缺则带构建指引报错。
  s.vendored_frameworks = framework_path
  s.prepare_command = <<-CMD
    if [ ! -d "#{framework_path}" ]; then
      src="../../flowtrace-kmp/flowtrace-sdk/build/XCFrameworks/release/FlowtraceKit.xcframework"
      if [ -d "$src" ]; then
        echo "[Flowtrace] 从 KMP 构建产出拷贝 FlowtraceKit.xcframework"
        mkdir -p ios/Frameworks
        cp -R "$src" ios/Frameworks/
      else
        echo "error: [Flowtrace] 缺少 #{framework_path}，且 KMP 构建产出不存在。请先执行："
        echo "error:   cd sdk/flowtrace-kmp && DEVELOPER_DIR=/Applications/Xcode.app/Contents/Developer ./gradlew :flowtrace-sdk:assembleFlowtraceKitXCFramework"
        exit 1
      fi
    fi
  CMD

  install_modules_dependencies(s)
end
