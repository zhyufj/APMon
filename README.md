# APMon — 简易 Android 性能监控工具

一个轻量级的 Android 性能监测小工具，通过 ADB 采集数据，浏览器端实时展示。受 PerfDog 启发，但功能有限，仅覆盖常用的基础指标。

**适用于**：Unity 手游的日常性能摸底、普通 App 的轻量测试。不适用于需要高精度、深度系统追踪（Systrace/GPU Counter）的生产级场景。

## 快速开始

```bash
# 1. 手机开启 USB 调试，连接电脑
adb devices

# 2. 直接运行
./apmon.exe

# 3. 浏览器自动打开 http://localhost:8080
#    选择设备 → 选择进程 → 开始监控
```

## 环境要求

- Windows 10/11
- Android 设备（USB 调试已开启）
- ADB 已加入 PATH

> 如需从源码构建：Go 1.21+，执行 `go build -o apmon.exe .`

## 功能列表

| 指标 | 说明 | 数据来源 |
|------|------|----------|
| CPU 使用率 | 整机 / 应用进程 | `/proc/stat` / `/proc/pid/stat` |
| CPU 平均频率 | 所有核心均值 | `/sys/.../cpufreq/scaling_cur_freq` |
| 内存 | PSS / Java Heap / 使用率 | `dumpsys meminfo` |
| FPS | 游戏帧率（BLAST 层） | `dumpsys SurfaceFlinger` |
| Jank / BigJank / Stutter | 卡顿检测 | `dumpsys gfxinfo framestats` |
| 电池 | 电量 / 温度 | `dumpsys battery` |
| SOC 温度 | 芯片封装温度 | `/sys/class/thermal/` |
| 网络流量 | 上下行速率 | `/proc/net/dev` |

已知不足：
- GPU 使用率/频率 **不支持**（需要 root 权限）
- Jank 依赖 gfxinfo framestats，部分游戏可能采集不到逐帧数据
- 不支持 iOS、模拟器、云真机
- 无功耗（mW）检测、无 Systrace 深度分析

## FPS 检测层级

```
L1: dumpsys SurfaceFlinger → BLAST 层 frame=N 计数器  (主力，适用游戏)
L2: dumpsys gfxinfo framestats → PROFILEDATA         (HWUI 应用)
L3: dumpsys gfxinfo → Total frames rendered          (兜底)
```

## Jank 判定算法

参照 PerfDog 双条件判定，基于 gfxinfo framestats 提供的逐帧 Vsync 时间戳：

- **Jank**: 帧时间 > max(前 3 帧平均 × 2, 83.33ms)
- **BigJank**: 帧时间 > max(前 3 帧平均 × 2, 125ms)
- **Stutter**: 累计 Jank 时长 / 累计测试时长 × 100%

> ⚠️ 注意：Android 14+ BLAST 架构下，`--latency` 接口不再返回帧时间戳，因此改为从 gfxinfo PROFILEDATA 取 Vsync 时间戳计算。该方式依赖 HWUI 上报，游戏帧覆盖率可能不如 PerfDog 的私有采集通道。

附带了 55 个测试用例（Excel）和一份测试报告（DOCX），用于功能验证和向上汇报。

## 项目结构

```
├── main.go              # 入口
├── go.mod
├── adb/
│   └── collector.go     # ADB 数据采集核心
├── ui/
│   ├── webview.go       # HTTP API + 报告生成
│   └── template/
│       └── index.html   # 前端界面 (Chart.js)
├── utils/
├── 用例.md              # 测试用例文档
├── APMon_test_v2.xlsx   # 测试用例表格（55例）
└── APMon测试报告_v3.docx # 测试报告
```

## 参考

- PerfDog（腾讯 WeTest）— 行业领先的移动性能测试平台
- Android `dumpsys` 系列文档
- Chart.js — 前端图表库

## License

MIT
