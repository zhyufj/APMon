package adb

import (
	"bufio"
	"fmt"
	"os/exec"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Collector ADB数据采集器
type Collector struct {
	deviceID       string
	processID      string
	processName    string // 进程名/包名
	intervalMs     int
	running        bool
	mu             sync.RWMutex
	data           []Metrics
	stopCh         chan struct{}
	lastFrameCount int64 // 上次采集时的总帧数

	// FPS专用字段
	lastGFXFrameTimestamps   []int64  // 上一轮gfxinfo的帧时间戳
	lastFPSCallTime          int64    // 上次调用FPS方法的时间戳(ms)
	cachedFPS                float64  // 缓存的FPS值
	cachedFPSValid           bool     // 缓存的FPS是否有效（区分"未检测到"和"检测为0"）
	surfaceFlingerCandidates []string // SurfaceFlinger匹配的layer列表

	// Total Frames fallback 专用字段
	lastTotalFramesTime  int64
	lastTotalFramesCount int64

	// SurfaceFlinger dump 帧计数器追踪 (游戏主力方案)
	lastSFDumpTime  int64
	lastSFFrameNum  int64 // 上次读取的 frame=N 计数器值
	sfRefreshPeriod int64 // 屏幕刷新周期(ns), 用于FPS上限

	// gfxinfo framestats delta 追踪
	lastGFXFrameTime    int64 // 上次gfxinfo采集时间(ms)
	lastGFXLatestFrame  int64 // 上次gfxinfo最新帧的时间戳

	// FrameTimeline delta 追踪
	lastFTLatestFrame int64 // 上次FrameTimeline最新帧时间戳
	lastFTFrameTime   int64 // 上次FrameTimeline采集时间(ms)

	// SurfaceFlinger delta 追踪
	lastSFLatestFrame int64 // 上次SurfaceFlinger最新帧时间戳
	lastSFFrameTime   int64 // 上次SurfaceFlinger采集时间(ms)

	// CPU delta 追踪 (用于 /proc/stat 差值计算)
	lastCPUTotal  uint64
	lastCPUIdle   uint64
	lastCPUValid  bool
	cpuCores      float64
	cpuCoresValid bool

	// App CPU delta 追踪 (用于 /proc/<pid>/stat 差值计算)
	lastAppCPUTicks uint64
	lastAppCPUValid bool
	lastAppCPUTime  int64 // ms

	// Network delta 追踪
	lastNetRxBytes uint64
	lastNetTxBytes uint64
	lastNetValid   bool

	// Jank 追踪
	prevFrameTimes       []float64 // 前几帧的 FTime(ms)，用于Jank动态阈值
	totalJankTime        float64   // 累计Jank时长(ms)
	totalTestTime        float64   // 累计测试时长(ms)
	jankCount            int       // 累计Jank次数
	bigJankCount         int       // 累计BigJank次数
	lastGFXInfoVsync int64 // 上次看到的最近Vsync时间戳(ns)，避免帧重复计算
}

// Metrics 单次采集的数据
type Metrics struct {
	Timestamp      int64   // 时间戳(ms)
	CPU            float64 // CPU使用率%
	CPUApp         float64 // 应用CPU%
	MemoryTotal    float64 // 总内存(MB)
	MemoryUsed     float64 // 已用内存(MB)
	MemoryPercent  float64 // 内存使用率%
	MemoryJavaHeap uint64  // Java堆(MB)
	FPS            float64 // 帧率
	FrameTime      float64 // 帧时间(ms)
	Jank           int     // 本次采样周期内的Jank次数
	BigJank        int     // 本次采样周期内的BigJank次数
	Stutter        float64 // 累计卡顿率(%)
	BatteryLevel   int     // 电池电量%
	BatteryTemp    float64 // 电池温度(℃)
	SOCTemp        float64 // SOC温度(℃)
	NetworkRx      float64 // 网络接收(KB/s)
	NetworkTx      float64 // 网络发送(KB/s)
	CPUFreq        float64 // CPU平均频率(MHz)
}

// NewCollector 创建采集器
func NewCollector() *Collector {
	return &Collector{
		intervalMs: 1000,
		data:       make([]Metrics, 0),
		stopCh:     make(chan struct{}),
	}
}

// ListDevices 获取设备列表
func (c *Collector) ListDevices() ([]string, error) {
	cmd := exec.Command("adb", "devices")
	output, err := cmd.Output()
	if err != nil {
		return nil, err
	}

	var devices []string
	scanner := bufio.NewScanner(strings.NewReader(string(output)))
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, "device") && !strings.Contains(line, "List") {
			parts := strings.Fields(line)
			if len(parts) >= 2 {
				devices = append(devices, parts[0])
			}
		}
	}
	return devices, nil
}

// SetDevice 设置目标设备
func (c *Collector) SetDevice(deviceID string) {
	c.deviceID = deviceID
}

// SetProcess 设置目标进程
func (c *Collector) SetProcess(processID string) {
	c.processID = processID
}

// SetProcessName 设置目标进程名
func (c *Collector) SetProcessName(name string) {
	c.processName = name
}

// SetInterval 设置采样间隔(ms)
func (c *Collector) SetInterval(ms int) {
	c.intervalMs = ms
}

// Start 开始采集
func (c *Collector) Start(onData func(Metrics)) {
	c.mu.Lock()
	c.running = true
	c.data = make([]Metrics, 0)
	// 重置所有 delta 追踪状态
	c.lastFrameCount = 0
	c.lastGFXFrameTimestamps = nil
		c.lastGFXFrameTime = 0
		c.lastGFXLatestFrame = 0
		c.lastFTLatestFrame = 0
		c.lastFTFrameTime = 0
		c.lastSFLatestFrame = 0
		c.lastSFFrameTime = 0
	c.lastFPSCallTime = 0
	c.cachedFPS = 0
	c.cachedFPSValid = false
	c.lastTotalFramesTime = 0
	c.lastTotalFramesCount = 0
	c.lastCPUValid = false
	c.lastCPUTotal = 0
	c.lastCPUIdle = 0
	c.lastAppCPUValid = false
	c.lastAppCPUTicks = 0
	c.lastAppCPUTime = 0
		c.lastSFDumpTime = 0
		c.lastSFFrameNum = 0
		c.prevFrameTimes = nil
		c.totalJankTime = 0
		c.totalTestTime = 0
		c.jankCount = 0
		c.bigJankCount = 0
		c.lastGFXInfoVsync = 0
	c.mu.Unlock()

	// 启动时初始化gfxinfo
	c.InitGfxInfo()

	go c.collectLoop(onData)
}

// Stop 停止采集
func (c *Collector) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.running {
		return // 防止重复停止
	}
	c.running = false
	close(c.stopCh)
	c.stopCh = make(chan struct{})
}

// GetData 获取采集数据
func (c *Collector) GetData() []Metrics {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.data
}

// GetDevice 获取设备ID
func (c *Collector) GetDevice() string {
	return c.deviceID
}

func (c *Collector) collectLoop(onData func(Metrics)) {
	// 首次采集网络基准
	prevNetStats := c.getNetworkStats()
	prevNetTime := time.Now().UnixMilli()

	for {
		select {
		case <-c.stopCh:
			return
		default:
		}

		loopStart := time.Now()
		m := Metrics{
			Timestamp: loopStart.UnixMilli(),
		}

		// 采集各项数据
		m.CPU, _ = c.getCPUUsage()
		m.CPUApp, _ = c.getAppCPU()
		m.MemoryTotal, m.MemoryUsed, m.MemoryPercent, m.MemoryJavaHeap = c.getMemory()
		m.FPS, m.FrameTime = c.getFPS()
		m.Jank, m.BigJank, m.Stutter = c.getJankFromGFXInfo()
		m.BatteryLevel, m.BatteryTemp = c.getBattery()
		m.SOCTemp = c.getSOCTemperature()

		// 网络流量 - 使用实际时间差计算速率
		currNetStats := c.getNetworkStats()
		currNetTime := time.Now().UnixMilli()
		if prevNetStats != nil && currNetStats != nil {
			timeDelta := float64(currNetTime-prevNetTime) / 1000.0 // 秒
			if timeDelta > 0 && currNetStats.RxBytes >= prevNetStats.RxBytes && currNetStats.TxBytes >= prevNetStats.TxBytes {
				rxDiff := float64(currNetStats.RxBytes - prevNetStats.RxBytes)
				txDiff := float64(currNetStats.TxBytes - prevNetStats.TxBytes)
				m.NetworkRx = rxDiff / timeDelta / 1024 // KB/s
				m.NetworkTx = txDiff / timeDelta / 1024
			}
		}
		prevNetStats = currNetStats
		prevNetTime = currNetTime

		// CPU频率
		m.CPUFreq = c.getCPUFrequency()

		// 存储数据
		c.mu.Lock()
		c.data = append(c.data, m)
		c.mu.Unlock()

		onData(m)

		// 计算实际采集耗时，调整 sleep 时间以保持精确的采样间隔
		elapsed := time.Since(loopStart)
		sleepDuration := time.Duration(c.intervalMs)*time.Millisecond - elapsed
		if sleepDuration > 0 {
			time.Sleep(sleepDuration)
		}
	}
}

// 获取设备总CPU使用率 (基于 /proc/stat 差值)
func (c *Collector) getCPUUsage() (float64, error) {
	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "cat", "/proc/stat")
	output, err := cmd.Output()
	if err != nil {
		return 0, err
	}

	text := string(output)
	// 解析第一行 cpu  total: cpu  user nice sys idle iowait irq softirq steal ...
	lines := strings.Split(text, "\n")
	if len(lines) == 0 {
		return 0, fmt.Errorf("empty /proc/stat")
	}

	cpuLine := lines[0]
	if !strings.HasPrefix(cpuLine, "cpu ") {
		return 0, fmt.Errorf("unexpected /proc/stat format")
	}

	fields := strings.Fields(cpuLine)
	if len(fields) < 5 {
		return 0, fmt.Errorf("not enough fields in /proc/stat")
	}

	// 解析各字段: user(1), nice(2), system(3), idle(4), iowait(5), irq(6), softirq(7), steal(8)
	var cpuVals [8]uint64
	for i := 0; i < 8 && i+1 < len(fields); i++ {
		cpuVals[i], _ = strconv.ParseUint(fields[i+1], 10, 64)
	}

	// 计算总时间
	total := cpuVals[0] + cpuVals[1] + cpuVals[2] + cpuVals[3] + cpuVals[4] + cpuVals[5] + cpuVals[6] + cpuVals[7]
	idle := cpuVals[3] + cpuVals[4] // idle + iowait

	// 获取核心数（只获取一次）
	if !c.cpuCoresValid {
		coresCmd := exec.Command("adb", "-s", c.deviceID, "shell", "cat", "/proc/cpuinfo")
		cpuInfo, _ := coresCmd.Output()
		// 统计 "processor" 出现的次数即为核心数
		cores := float64(strings.Count(string(cpuInfo), "processor\t"))
		if cores <= 0 {
			cores = float64(strings.Count(string(cpuInfo), "processor"))
		}
		if cores <= 0 {
			cores = 1 // fallback
		}
		c.cpuCores = cores
		c.cpuCoresValid = true
	}

	// 首次采集：保存基准值，返回 0（需要两次差值）
	if !c.lastCPUValid {
		c.lastCPUTotal = total
		c.lastCPUIdle = idle
		c.lastCPUValid = true
		return 0, nil
	}

	// 计算差值
	totalDelta := total - c.lastCPUTotal
	idleDelta := idle - c.lastCPUIdle

	// 更新基准值
	c.lastCPUTotal = total
	c.lastCPUIdle = idle

	if totalDelta == 0 {
		return 0, nil
	}

	// CPU利用率 = (总差分 - 空闲差分) / 总差分 * 100
	// 注意：/proc/stat 返回的是所有核心的总和，所以结果除以核心数得到平均单核百分比
	cpuPercent := float64(totalDelta-idleDelta) / float64(totalDelta) * 100

	return cpuPercent, nil
}

// 获取应用CPU使用率 (基于 /proc/<pid>/stat 差值)
func (c *Collector) getAppCPU() (float64, error) {
	if c.processID == "" {
		return 0, nil
	}

	// 读取 /proc/<pid>/stat
	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "cat", fmt.Sprintf("/proc/%s/stat", c.processID))
	output, err := cmd.Output()
	if err != nil {
		return 0, err
	}

	text := strings.TrimSpace(string(output))
	// 格式: pid (comm) state ... utime(14) stime(15) cutime(16) cstime(17) ...
	// Note: comm 字段可能包含空格和括号，需要特殊处理
	// 找到最后一个 ')' 的位置，之后的所有字段都是空格分隔的
	lastParen := strings.LastIndex(text, ")")
	if lastParen < 0 {
		return 0, fmt.Errorf("unexpected /proc/pid/stat format")
	}

	rest := strings.TrimSpace(text[lastParen+1:])
	fields := strings.Fields(rest)
	// fields[0]=state, fields[11]=utime(14th field after comm), fields[12]=stime
	// Actually: the fields after comm are:
	// 0: state, 1: ppid, ..., 11: utime, 12: stime, 13: cutime, 14: cstime
	if len(fields) < 15 {
		return 0, fmt.Errorf("not enough fields in /proc/pid/stat: got %d", len(fields))
	}

	utime, _ := strconv.ParseUint(fields[11], 10, 64)
	stime, _ := strconv.ParseUint(fields[12], 10, 64)
	cutime, _ := strconv.ParseUint(fields[13], 10, 64)
	cstime, _ := strconv.ParseUint(fields[14], 10, 64)

	// 进程总 CPU ticks (包括子线程)
	procTicks := utime + stime + cutime + cstime
	now := time.Now().UnixMilli()

	if !c.lastAppCPUValid {
		c.lastAppCPUTicks = procTicks
		c.lastAppCPUTime = now
		c.lastAppCPUValid = true
		return 0, nil
	}

	// 计算差值
	ticksDelta := procTicks - c.lastAppCPUTicks
	timeDelta := now - c.lastAppCPUTime

	c.lastAppCPUTicks = procTicks
	c.lastAppCPUTime = now

	if timeDelta <= 0 || ticksDelta == 0 {
		return 0, nil
	}

	// 获取时钟频率 (CLK_TCK)
	clkTckCmd := exec.Command("adb", "-s", c.deviceID, "shell", "getconf", "CLK_TCK")
	clkTckOutput, err := clkTckCmd.Output()
	var clkTck float64 = 100 // 默认 100Hz (Android 标准)
	if err == nil {
		clkTck, _ = strconv.ParseFloat(strings.TrimSpace(string(clkTckOutput)), 64)
	}
	if clkTck <= 0 {
		clkTck = 100
	}

	// CPU利用率 = (ticks差值 / clock频率) / 时间差值 * 100
	cpuPercent := (float64(ticksDelta) / clkTck) / (float64(timeDelta) / 1000.0) * 100

	// 确保有核心数
	if !c.cpuCoresValid {
		coresCmd := exec.Command("adb", "-s", c.deviceID, "shell", "cat", "/proc/cpuinfo")
		cpuInfo, _ := coresCmd.Output()
		cores := float64(strings.Count(string(cpuInfo), "processor\t"))
		if cores <= 0 {
			cores = float64(strings.Count(string(cpuInfo), "processor"))
		}
		if cores <= 0 {
			cores = 1
		}
		c.cpuCores = cores
		c.cpuCoresValid = true
	}

	// 如果有多核，进程CPU使用率不会超过 100% * cores
	// 但这里返回的是相对于单核的百分比，与PerfDog保持一致
	if cpuPercent > 100*c.cpuCores {
		cpuPercent = 100 * c.cpuCores
	}
	if cpuPercent < 0 {
		cpuPercent = 0
	}

	return cpuPercent, nil
}

// 获取内存信息
func (c *Collector) getMemory() (total, used, percent float64, javaHeap uint64) {
	if c.processID == "" {
		return 0, 0, 0, 0
	}

	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "meminfo", c.processID)
	output, err := cmd.Output()
	if err != nil {
		return 0, 0, 0, 0
	}

	text := string(output)
	lines := strings.Split(text, "\n")

	// 先获取设备总内存
	cmd2 := exec.Command("adb", "-s", c.deviceID, "shell", "cat", "/proc/meminfo")
	meminfo, _ := cmd2.Output()
	reMemTotal := regexp.MustCompile(`MemTotal:\s*(\d+)`)
	if m := reMemTotal.FindSubmatch(meminfo); len(m) >= 2 {
		totalKB, _ := strconv.ParseFloat(string(m[1]), 64)
		total = totalKB / 1024 // MB
	}

	for _, line := range lines {
		// 查找 TOTAL 行: "        TOTAL    38345    23300    22300..."
		// 不同格式: "TOTAL PSS: ..." 或 "TOTAL: ..." 或 "   TOTAL  ..."
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "TOTAL") {
			fields := strings.Fields(line)
			// 跳过 "TOTAL" 字段本身，找第一个纯数字
			for i := 1; i < len(fields); i++ {
				val, err := strconv.ParseFloat(fields[i], 64)
				if err == nil && val > 0 {
					used = val / 1024 // KB -> MB
					if total > 0 {
						percent = used / total * 100
					}
					break
				}
			}
			// 不 break; 继续解析 Java Heap 字段
		}

		// Java堆 - 兼容多种格式: "Java Heap:", "Java Heap", "Dalvik Heap"
		if strings.Contains(line, "Java Heap") || strings.Contains(line, "Dalvik Heap") {
			fields := strings.Fields(line)
			// 跳过标签，找第一个数字
			for i := 1; i < len(fields); i++ {
				// 跳过可能存在的冒号
				val, err := strconv.ParseUint(strings.TrimRight(fields[i], ":"), 10, 64)
				if err == nil && val > 0 {
					javaHeap = val / 1024 // KB -> MB
					break
				}
			}
		}

		// 也尝试解析 "PSS" 形式
		if strings.Contains(line, "TOTAL PSS:") || strings.Contains(line, "Total PSS:") {
			re := regexp.MustCompile(`(\d+)`)
			if matches := re.FindStringSubmatch(line); len(matches) >= 2 {
				if pssVal, err := strconv.ParseFloat(matches[1], 64); err == nil && pssVal > 0 {
					used = pssVal / 1024 // KB -> MB
					if total > 0 {
						percent = used / total * 100
					}
				}
			}
		}
	}
	return
}

// 获取FPS - 按优先级：SFDump > gfxinfo > SurfaceFlinger latency > TotalFrames > 0
func (c *Collector) getFPS() (fps, frameTime float64) {
	if c.processName == "" {
		return 0, 0
	}

	// 调用频率限制：如果距离上次调用不到800ms且有有效缓存，直接返回缓存
	// 但如果缓存无效（未检测到FPS），必须重试检测
	now := time.Now().UnixMilli()
	if c.lastFPSCallTime > 0 && now-c.lastFPSCallTime < 800 {
		if c.cachedFPSValid && c.cachedFPS > 0 {
			return c.cachedFPS, 1000 / c.cachedFPS
		}
	}
	c.lastFPSCallTime = now

	// 计算FPS上限：优先用屏幕刷新率，否则默认120
	maxFPS := 120.0
	if c.sfRefreshPeriod > 0 {
		maxFPS = 1e9 / float64(c.sfRefreshPeriod) * 1.1
	}

	// L1: SF dump frame=N 计数器 (主力，全App通用)
	fps = c.getFPSFromSFDump()
	if fps > 0 && fps <= maxFPS {
		c.cachedFPS = fps
		c.cachedFPSValid = true
		return fps, 1000 / fps
	}

	// L2: gfxinfo framestats (PROFILEDATA，L1失败时的主力备选)
	fps = c.getFPSFromGFXInfo()
	if fps > 0 && fps <= maxFPS {
		c.cachedFPS = fps
		c.cachedFPSValid = true
		return fps, 1000 / fps
	}

	// L3: gfxinfo Total frames (兜底)
	fps = c.getFPSFromTotalFrames()
	if fps > 0 && fps <= maxFPS {
		c.cachedFPS = fps
		c.cachedFPSValid = true
		return fps, 1000 / fps
	}

	// 所有方法都失败
	c.cachedFPS = 0
	c.cachedFPSValid = false
	return 0, 0
}

// extractSFLayerName 从 --list 输出中提取真正的 layer 名称。
// 兼容两种格式:
//   "SurfaceView[com.x.app/act](BLAST)#123" → 原样返回
//   "RequestedLayerState{fe1b5db SurfaceView[com.x.app/act](BLAST)#123 parentId=...}" → 提取中间部分
func extractSFLayerName(raw string) string {
	raw = strings.TrimSpace(raw)
	// 如果是 RequestedLayerState{...} 包裹格式，提取 {...内部...}
	if strings.HasPrefix(raw, "RequestedLayerState{") {
		inner := strings.TrimPrefix(raw, "RequestedLayerState{")
		if idx := strings.LastIndex(inner, "}"); idx >= 0 {
			inner = inner[:idx]
		}
		// inner 格式: "fe1b5db SurfaceView[com.x.app/act](BLAST)#123 parentId=456"
		// 去除开头的 hash ID 和末尾的 parentId=...
		parts := strings.Fields(inner)
		if len(parts) >= 2 {
			// 找第一个包含包名或 SurfaceView 的字段
			for _, p := range parts {
				if strings.Contains(p, "[") || strings.Contains(p, "(") {
					return p
				}
			}
			// fallback: 返回最长的那个字段
			longest := parts[0]
			for _, p := range parts {
				if len(p) > len(longest) {
					longest = p
				}
			}
			return longest
		}
		return inner
	}
	return raw
}

// Level 1: SurfaceFlinger dump 解析 — 读 BLAST layer 的 frame=N 计数器
// 兼容所有渲染方式（HWUI / OpenGL / Vulkan），不依赖 --latency
func (c *Collector) getFPSFromSFDump() float64 {
	// 1. 获取完整的 dumpsys SurfaceFlinger 输出
	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "SurfaceFlinger")
	out, err := cmd.Output()
	if err != nil {
		return 0
	}
	text := string(out)
	now := time.Now().UnixMilli() // 在dump完成后计时，确保时间差准确

	// 2. 找包含进程名的 BLAST layer，提取 frame=N
	// 格式:  Layer [NNNNN] fe1b5db SurfaceView[com.x.app/act](BLAST)#NNNNN
	//         visible reason= buffer=NNNNNN frame=44243 contentDirty
	var frameNum int64
	bestLen := 0
	inTargetLayer := false

	for _, line := range strings.Split(text, "\n") {
		trimmed := strings.TrimSpace(line)

		// 检测是否进入了目标 BLAST layer
		if strings.HasPrefix(trimmed, "Layer [") && strings.Contains(trimmed, c.processName) && strings.Contains(trimmed, "(BLAST)") {
			inTargetLayer = true
			// 缓存 layer 名（用于调试）
			if len(trimmed) > bestLen {
				bestLen = len(trimmed)
			}
			continue
		}

		// 如果进入了目标 layer，查找 frame=N
		if inTargetLayer && strings.Contains(trimmed, "frame=") {
			re := regexp.MustCompile(`frame=(\d+)`)
			if m := re.FindStringSubmatch(trimmed); len(m) >= 2 {
				if n, err := strconv.ParseInt(m[1], 10, 64); err == nil && n > frameNum {
					frameNum = n
				}
			}
		}

		// 如果遇到下一个 Layer [ 开头，退出目标 layer
		if inTargetLayer && strings.HasPrefix(trimmed, "Layer [") && !strings.Contains(trimmed, c.processName) {
			inTargetLayer = false
		}

		// 解析刷新周期（只做一次）
		if c.sfRefreshPeriod <= 0 && strings.HasPrefix(line, "presentationDeadlineNanos=") {
			re := regexp.MustCompile(`presentationDeadlineNanos=(\d+)`)
			if m := re.FindStringSubmatch(line); len(m) >= 2 {
				c.sfRefreshPeriod, _ = strconv.ParseInt(m[1], 10, 64)
			}
		}
	}

	// 如果没找到 presentationDeadline，从 --latency 首行读取
	if c.sfRefreshPeriod <= 0 && bestLen > 0 {
		// 用 --list 拿第一个 layer 名，然后 --latency 取刷新周期（只试一次）
		listCmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "SurfaceFlinger", "--list")
		if listOut, err := listCmd.Output(); err == nil {
			for _, l := range strings.Split(string(listOut), "\n") {
				if strings.Contains(l, c.processName) {
					layer := extractSFLayerName(l)
					latCmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "SurfaceFlinger", "--latency", layer)
					if latOut, err := latCmd.Output(); err == nil {
						if rp, err := strconv.ParseInt(strings.TrimSpace(strings.Split(string(latOut), "\n")[0]), 10, 64); err == nil && rp > 0 {
							c.sfRefreshPeriod = rp
						}
					}
					break
				}
			}
		}
	}

	if frameNum <= 0 {
		return 0
	}

	// 3. Delta 计算
	if c.lastSFDumpTime == 0 {
		c.lastSFDumpTime = now
		c.lastSFFrameNum = frameNum
		return 0
	}

	delta := frameNum - c.lastSFFrameNum
	c.lastSFFrameNum = frameNum

	if delta <= 0 {
		return 0
	}

	timeDelta := float64(now-c.lastSFDumpTime) / 1000.0
	c.lastSFDumpTime = now

	if timeDelta <= 0.1 {
		return 0
	}

	fps := float64(delta) / timeDelta
	maxFPS := 240.0
	if c.sfRefreshPeriod > 0 {
		maxFPS = 1e9 / float64(c.sfRefreshPeriod) * 1.1
	}
	if fps > 0 && fps <= maxFPS {
		return fps
	}
	return 0
}

// InitGfxInfo 启动时初始化gfxinfo (不reset，保留历史帧数据用于delta计算)
// getJankFromGFXInfo 通过 dumpsys gfxinfo framestats 获取逐帧 Vsync 时间戳
// 对每帧计算真实的帧时间，然后应用PerfDog双条件Jank判定
// Android 14+ BLAST架构不支持 --latency 获取帧时间戳，改用 PROFILEDATA
func (c *Collector) getJankFromGFXInfo() (jank, bigJank int, stutter float64) {
	if c.processName == "" {
		return 0, 0, 0
	}

	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "gfxinfo", c.processName, "framestats")
	out, err := cmd.Output()
	if err != nil {
		return 0, 0, 0
	}

	text := string(out)

	// 找到 PROFILEDATA 段
	idx := strings.Index(text, "---PROFILEDATA---")
	if idx < 0 {
		return 0, 0, 0
	}
	profiledata := text[idx+len("---PROFILEDATA---"):]

	// 解析每一帧: CSV格式，24列，第3列(0-indexed col 2)是 Vsync 时间戳(ns)
	var allTimestamps []int64
	for _, line := range strings.Split(profiledata, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || !strings.Contains(line, ",") {
			continue
		}
		fields := strings.Split(line, ",")
		if len(fields) < 3 {
			continue
		}
		// fields[2] = Vsync 时间戳 (nanoseconds since boot)
		ts, err := strconv.ParseInt(strings.TrimSpace(fields[2]), 10, 64)
		if err != nil || ts <= 0 {
			continue
		}
		allTimestamps = append(allTimestamps, ts)
	}

	if len(allTimestamps) == 0 {
		return 0, 0, 0
	}

	// 排序，过滤出上次采集之后的新帧
	sort.Slice(allTimestamps, func(i, j int) bool { return allTimestamps[i] < allTimestamps[j] })

	var newTimestamps []int64
	for _, ts := range allTimestamps {
		if ts > c.lastGFXInfoVsync {
			newTimestamps = append(newTimestamps, ts)
		}
	}

	// 首次采集：只记录基线，不计算Jank（PROFILEDATA包含历史帧，帧间可能有长间隔）
	if c.lastGFXInfoVsync == 0 {
		c.lastGFXInfoVsync = newTimestamps[len(newTimestamps)-1]
		return 0, 0, 0
	}

	if len(newTimestamps) <= 1 {
		if len(newTimestamps) == 1 {
			c.lastGFXInfoVsync = newTimestamps[0]
		}
		return 0, 0, 0
	}

	// 对每个新帧计算帧时间，应用 PerfDog 双条件 Jank 判定
	newJank := 0
	newBigJank := 0
	newJankTime := 0.0
	newTotalTime := 0.0

	for i := 1; i < len(newTimestamps); i++ {
		ft := float64(newTimestamps[i]-newTimestamps[i-1]) / 1e6 // ns→ms

		// 过滤异常值
		if ft <= 0 || ft > 1000 {
			continue
		}

		newTotalTime += ft

		// PerfDog 动态阈值: max(前3帧平均×2, 83.33ms)
		dynThreshold := 83.33
		n := len(c.prevFrameTimes)
		if n >= 3 {
			avg := (c.prevFrameTimes[n-1] + c.prevFrameTimes[n-2] + c.prevFrameTimes[n-3]) / 3.0
			dynThreshold = avg * 2.0
			if dynThreshold < 83.33 {
				dynThreshold = 83.33
			}
		}

		// 滑动窗口: 保留最近5帧
		c.prevFrameTimes = append(c.prevFrameTimes, ft)
		if len(c.prevFrameTimes) > 5 {
			c.prevFrameTimes = c.prevFrameTimes[1:]
		}

		// Jank: ft > dynThreshold (双条件: 动态阈值 + 83.33ms 下限)
		if ft > dynThreshold {
			newJank++
			newJankTime += ft
		}
		// BigJank: ft > dynThreshold && ft > 125ms
		if ft > dynThreshold && ft > 125.0 {
			newBigJank++
		}
	}

	// 更新累计状态
	c.lastGFXInfoVsync = newTimestamps[len(newTimestamps)-1]
	c.totalTestTime += newTotalTime
	c.totalJankTime += newJankTime
	c.jankCount += newJank
	c.bigJankCount += newBigJank

	if c.totalTestTime > 0 {
		stutter = c.totalJankTime / c.totalTestTime * 100.0
	}

	return newJank, newBigJank, stutter
}

func (c *Collector) InitGfxInfo() {
	if c.processName == "" { return }
	// 预热gfxinfo，不reset（保留已有帧数据）
	exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "gfxinfo", c.processName).Output()
}

// Level 1: 从FrameTimeline获取FPS
func (c *Collector) getFPSFromFrameTimeline() float64 {
	// 尝试通过 dumpsys SurfaceFlinger --frametimeline 获取
	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "SurfaceFlinger", "--frametimeline")
	output, err := cmd.Output()

	// 如果不支持 --frametimeline，尝试其他变体
	if err != nil {
		cmd = exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "SurfaceFlinger", "--frame-timeline")
		output, err = cmd.Output()
	}
	if err != nil {
		return 0
	}

	text := string(output)

	// 快速检查：输出中是否包含帧时间戳数据
	if !strings.Contains(text, "-->") && !strings.Contains(text, "presentTime") {
		return 0
	}

	// 打印输出用于调试
	fmt.Println(text[:min(len(text), 500)])
	fmt.Println("==========================")

	// 查找时间戳 - 兼容不同位数的纳秒时间戳
	var presentTimes []int64
	lines := strings.Split(text, "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "===") || strings.HasPrefix(line, "FrameTimeline") {
			continue
		}

		// 匹配数字（至少10位，涵盖各种可能的纳秒时间戳）
		re := regexp.MustCompile(`\b(\d{10,})\b`)
		matches := re.FindAllString(line, -1)
		for _, m := range matches {
			if t, err := strconv.ParseInt(m, 10, 64); err == nil && t > 1e9 && t < 9e18 {
				presentTimes = append(presentTimes, t)
			}
		}
	}

	if len(presentTimes) < 2 {
		return 0
	}

	// 排序
	sort.Slice(presentTimes, func(i, j int) bool {
		return presentTimes[i] < presentTimes[j]
	})

	// Delta 法：统计比上次最新帧更新的帧数
	latestFrame := presentTimes[len(presentTimes)-1]
	now := time.Now().UnixMilli()

	newCount := 0
	if c.lastFTLatestFrame > 0 {
		for _, ts := range presentTimes {
			if ts > c.lastFTLatestFrame {
				newCount++
			}
		}
	} else {
		// 首次采集：保存基准
		c.lastFTLatestFrame = latestFrame
		c.lastFTFrameTime = now
		return 0
	}

	// 保存新基准
	c.lastFTLatestFrame = latestFrame

	if newCount <= 0 {
		return 0
	}

	// 计算时间间隔
	timeDelta := float64(now-c.lastFTFrameTime) / 1000.0
	c.lastFTFrameTime = now

	if timeDelta <= 0.1 {
		return 0
	}

	fps := float64(newCount) / timeDelta
	if fps > 0 && fps <= 240 {
		return fps
	}

	return 0
}

// Level 2: 从gfxinfo framestats获取FPS
// 格式：CSV数据行在前，---PROFILEDATA--- 标记在后，第3列(索引2)为Vsync时间戳(ns)
func (c *Collector) getFPSFromGFXInfo() float64 {
	if c.processName == "" {
		return 0
	}

	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "gfxinfo", c.processName, "framestats")
	output, err := cmd.Output()
	if err != nil {
		return 0
	}

	text := string(output)

	if strings.Contains(text, "Permission Denial") ||
		strings.Contains(text, "No such process") ||
		strings.Contains(text, "Unable to find process") {
		return 0
	}

	// 找到 ---PROFILEDATA--- 标记，数据行在它前面
	markerIdx := strings.Index(text, "---PROFILEDATA---")
	if markerIdx < 0 {
		return c.parseGFXInfoSimple(text)
	}

	// 取标记之前的文本，按行解析
	dataSection := text[:markerIdx]
	var frameTimestamps []int64
	for _, line := range strings.Split(dataSection, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || !strings.Contains(line, ",") {
			continue
		}
		fields := strings.Split(line, ",")
		if len(fields) < 3 {
			continue
		}
		// 第3列(索引2)是 Vsync 时间戳 (nanoseconds since boot)
		ts, err := strconv.ParseInt(strings.TrimSpace(fields[2]), 10, 64)
		if err != nil || ts <= 0 {
			continue
		}
		frameTimestamps = append(frameTimestamps, ts)
	}

	if len(frameTimestamps) == 0 {
		return c.parseGFXInfoSimple(text)
	}

	sort.Slice(frameTimestamps, func(i, j int) bool { return frameTimestamps[i] < frameTimestamps[j] })
	latestFrame := frameTimestamps[len(frameTimestamps)-1]
	now := time.Now().UnixMilli()

	// 首次采集：建立基准
	if c.lastGFXLatestFrame == 0 {
		c.lastGFXLatestFrame = latestFrame
		c.lastGFXFrameTime = now
		return 0
	}

	// 统计新帧
	newFrameCount := 0
	for _, ts := range frameTimestamps {
		if ts > c.lastGFXLatestFrame {
			newFrameCount++
		}
	}

	c.lastGFXLatestFrame = latestFrame

	if newFrameCount <= 0 {
		return 0
	}

	timeDelta := float64(now-c.lastGFXFrameTime) / 1000.0
	c.lastGFXFrameTime = now

	if timeDelta <= 0.1 {
		return 0
	}

	fps := float64(newFrameCount) / timeDelta
	if fps > 0 && fps <= 240 {
		return fps
	}

	return 0
}

// 解析gfxinfo简单格式（无PROFILEDATA时）
func (c *Collector) parseGFXInfoSimple(text string) float64 {
	// 查找FPS行 (某些ROM的gfxinfo会直接输出FPS)
	re := regexp.MustCompile(`FPS:\s*([\d.]+)`)
	if matches := re.FindStringSubmatch(text); len(matches) >= 2 {
		fps, _ := strconv.ParseFloat(matches[1], 64)
		if fps > 0 && fps <= 240 {
			return fps
		}
	}

	// 查找平均帧时间
	reFrame := regexp.MustCompile(`Avg frame time:\s*([\d.]+)ms`)
	if matches := reFrame.FindStringSubmatch(text); len(matches) >= 2 {
		frameTime, _ := strconv.ParseFloat(matches[1], 64)
		if frameTime > 0 {
			return 1000 / frameTime
		}
	}

	// 格式不兼容，返回0让上层fallback到L3处理
	return 0
}

// Level 4: 从gfxinfo总帧数计算FPS (最稳健的fallback)
func (c *Collector) getFPSFromTotalFrames() float64 {
	if c.processName == "" {
		return 0
	}

	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "gfxinfo", c.processName)
	output, err := cmd.Output()
	if err != nil {
		return 0
	}

	text := string(output)

	// 检查错误
	if strings.Contains(text, "Permission Denial") ||
		strings.Contains(text, "No such process") {
		return 0
	}

	// 查找 "Total frames rendered: NNNN"
	re := regexp.MustCompile(`Total frames rendered:\s*(\d+)`)
	matches := re.FindStringSubmatch(text)
	if len(matches) < 2 {
		return 0
	}

	totalFrames, err := strconv.ParseInt(matches[1], 10, 64)
	if err != nil || totalFrames <= 0 {
		return 0
	}

	now := time.Now().UnixMilli()

	// 首次采集，保存基准
	if c.lastTotalFramesTime == 0 || c.lastTotalFramesCount == 0 {
		c.lastTotalFramesTime = now
		c.lastTotalFramesCount = totalFrames
		return 0
	}

	delta := totalFrames - c.lastTotalFramesCount
	c.lastTotalFramesCount = totalFrames

	if delta <= 0 {
		return 0
	}

	// 时间间隔(秒)
	timeDelta := float64(now-c.lastTotalFramesTime) / 1000.0
	c.lastTotalFramesTime = now

	if timeDelta <= 0.1 {
		return 0
	}

	fps := float64(delta) / timeDelta
	// 合理性检查
	if fps > 0 && fps <= 240 {
		return fps
	}

	return 0
}

// Level 3: 从SurfaceFlinger latency获取FPS
func (c *Collector) getFPSFromSurfaceFlinger() float64 {
	// 先获取layer列表
	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "SurfaceFlinger", "--list")
	output, err := cmd.Output()
	if err != nil {
		return 0
	}

	surfaces := strings.Split(string(output), "\n")
	var candidates []string

	// 策略1: 匹配进程名（包名可能以多种形式出现）
	for _, surface := range surfaces {
		surface = strings.TrimSpace(surface)
		if surface == "" {
			continue
		}
		// 匹配包名 (例如 com.example.app)
		if strings.Contains(surface, c.processName) {
			candidates = append(candidates, extractSFLayerName(surface))
		}
	}

	// 策略2: 如果没有精确匹配，尝试查找 SurfaceView 类型的 layer
	if len(candidates) == 0 {
		// 先尝试从 dumpsys window 获取应用的 Surface 名称
		winCmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "window", "windows")
		winOutput, winErr := winCmd.Output()
		if winErr == nil {
			winText := string(winOutput)
			// 查找带进程名的Surface
			for _, winLine := range strings.Split(winText, "\n") {
				winLine = strings.TrimSpace(winLine)
				if strings.Contains(winLine, c.processName) && strings.Contains(winLine, "Surface") {
					// 提取可能匹配 SurfaceFlinger layer 的部分
					for _, surface := range surfaces {
						surface = strings.TrimSpace(surface)
						if surface == "" {
							continue
						}
						// 模糊匹配：检查 SurfaceFlinger layer 名中是否包含窗口名的一部分
						parts := strings.Split(winLine, " ")
						for _, part := range parts {
							if len(part) > 10 && strings.Contains(surface, part) {
								candidates = append(candidates, extractSFLayerName(surface))
								break
							}
						}
					}
				}
			}
		}

		// 策略3: 查找所有 SurfaceView 类型的 layer 作为最后手段
		if len(candidates) == 0 {
			for _, surface := range surfaces {
				surface = strings.TrimSpace(surface)
				if surface == "" {
					continue
				}
				if strings.Contains(surface, "SurfaceView") && !strings.Contains(surface, "SurfaceView[") {
					candidates = append(candidates, extractSFLayerName(surface))
				}
			}
		}
	}

	if len(candidates) == 0 {
		return 0
	}

	// 保存候选列表
	c.surfaceFlingerCandidates = candidates

	// 遍历所有候选layer，计算每个layer的FPS，选择最高的
	var maxFPS float64 = 0
	for _, layer := range candidates {
		cmd = exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "SurfaceFlinger", "--latency-clear", layer)
		output, err = cmd.Output()
		if err != nil {
			continue
		}

		text := string(output)

		// 检查错误
		if strings.Contains(text, "Permission Denial") ||
			strings.Contains(text, "No such layer") ||
			strings.Contains(text, "is not valid") {
			continue
		}

		lines := strings.Split(text, "\n")
		if len(lines) < 2 {
			continue
		}

		// 解析帧时间戳
		// 格式: 第一行是刷新周期(纳秒)，后续每行三个时间戳: present_time desired_present_time frame_start_time
		// 我们使用第一列 present_time 作为帧时间
		var frameTimes []int64
		for i, line := range lines {
			if i == 0 || strings.TrimSpace(line) == "" {
				continue
			}
			parts := strings.Fields(line)
			if len(parts) >= 1 {
				// 优先使用第一列 (present_time)
				frameTime, err := strconv.ParseInt(parts[0], 10, 64)
				if err != nil || frameTime <= 0 {
					// 退而求其次使用第三列 (frame_start_time)
					if len(parts) >= 3 {
						frameTime, err = strconv.ParseInt(parts[2], 10, 64)
						if err != nil || frameTime <= 0 {
							continue
						}
					} else {
						continue
					}
				}
				frameTimes = append(frameTimes, frameTime)
			}
		}

		if len(frameTimes) < 2 {
			continue
		}

		// 排序
		sort.Slice(frameTimes, func(i, j int) bool {
			return frameTimes[i] < frameTimes[j]
		})

		// Delta 法：统计比上次最新帧更新的帧数
		latestFrame := frameTimes[len(frameTimes)-1]
		newCount := 0
		if c.lastSFLatestFrame > 0 {
			for _, ts := range frameTimes {
				if ts > c.lastSFLatestFrame {
					newCount++
				}
			}
		}

		if newCount <= 0 {
			continue
		}

		now := time.Now().UnixMilli()
		timeDelta := float64(now-c.lastSFFrameTime) / 1000.0
		if timeDelta > 0.1 {
			fps := float64(newCount) / timeDelta
			if fps > 0 && fps <= 240 && fps > maxFPS {
				maxFPS = fps
			}
			c.lastSFLatestFrame = latestFrame
			c.lastSFFrameTime = now
		}
	}

	if maxFPS > 0 && maxFPS <= 240 {
		return maxFPS
	}

	return 0
}

// 获取电池信息
func (c *Collector) getBattery() (level int, temp float64) {
	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "battery")
	output, err := cmd.Output()
	if err != nil {
		return 100, 30.0
	}

	text := string(output)

	reLevel := regexp.MustCompile(`level:\s*(\d+)`)
	if matches := reLevel.FindStringSubmatch(text); len(matches) >= 2 {
		level, _ = strconv.Atoi(matches[1])
	}

	reTemp := regexp.MustCompile(`temperature:\s*(\d+)`)
	if matches := reTemp.FindStringSubmatch(text); len(matches) >= 2 {
		t, _ := strconv.Atoi(matches[1])
		temp = float64(t) / 10.0
	}

	return
}

// 获取SOC温度 (从 /sys/class/thermal/ 读取)
// 使用板级热敏电阻（cpu_therm / aoss-0 等），而非单个CPU核心结温
func (c *Collector) getSOCTemperature() float64 {
	cmd := exec.Command("adb", "-s", c.deviceID, "shell",
		"for z in /sys/class/thermal/thermal_zone*/type; do "+
			"t=$(cat \"${z%type}temp\" 2>/dev/null); "+
			"echo \"$(cat $z) $t\"; "+
			"done")
	output, err := cmd.Output()
	if err != nil {
		return 0
	}

	// 解析所有 thermal zone 到 map
	zones := make(map[string]float64) // typeName -> tempC
	for _, line := range strings.Split(string(output), "\n") {
		parts := strings.Fields(strings.TrimSpace(line))
		if len(parts) < 2 {
			continue
		}
		typeName := strings.ToLower(parts[0])
		tempRaw, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || tempRaw <= 0 || tempRaw > 200000 {
			continue
		}
		zones[typeName] = float64(tempRaw) / 1000.0
	}

	// L1: cpu_therm — 板级CPU热敏电阻，最准确的SOC温度
	if t, ok := zones["cpu_therm"]; ok && t > 0 {
		return t
	}

	// L2: aoss-0 — Qualcomm Always-On Subsystem，SOC内部传感器
	if t, ok := zones["aoss-0"]; ok && t > 0 {
		return t
	}

	// L3: quiet_therm / xo-therm — 板级参考温度
	var boardTemps []float64
	for _, name := range []string{"quiet_therm", "xo-therm", "pmic_therm"} {
		if t, ok := zones[name]; ok && t > 0 {
			boardTemps = append(boardTemps, t)
		}
	}
	if len(boardTemps) > 0 {
		maxT := boardTemps[0]
		for _, t := range boardTemps[1:] {
			if t > maxT {
				maxT = t
			}
		}
		return maxT
	}

	// L4: aoss-* 系列的最大值（不含具体CPU核心）
	var aossTemps []float64
	for name, t := range zones {
		if strings.HasPrefix(name, "aoss-") && t > 0 {
			aossTemps = append(aossTemps, t)
		}
	}
	if len(aossTemps) > 0 {
		maxT := aossTemps[0]
		for _, t := range aossTemps[1:] {
			if t > maxT {
				maxT = t
			}
		}
		return maxT
	}

	// L5: 排除 battery，取所有传感器的最大值（最后的兜底）
	var maxTemp float64
	for name, t := range zones {
		if strings.Contains(name, "battery") {
			continue
		}
		if t > maxTemp {
			maxTemp = t
		}
	}
	return maxTemp
}

// getCPUFrequency 获取CPU平均频率(MHz)
func (c *Collector) getCPUFrequency() float64 {
	cmd := exec.Command("adb", "-s", c.deviceID, "shell",
		"for f in /sys/devices/system/cpu/cpu*/cpufreq/scaling_cur_freq; do cat $f 2>/dev/null; done")
	output, err := cmd.Output()
	if err != nil {
		return 0
	}

	var sum int64
	var count int
	for _, line := range strings.Split(string(output), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		freq, err := strconv.ParseInt(line, 10, 64)
		if err != nil || freq <= 0 {
			continue
		}
		sum += freq
		count++
	}

	if count == 0 {
		return 0
	}
	return float64(int(float64(sum)/float64(count)/1000.0*10+0.5)) / 10.0
}

type netStats struct {
	RxBytes uint64
	TxBytes uint64
}

func (c *Collector) getNetworkStats() *netStats {
	// 使用系统级 /proc/net/dev 获取网络统计
	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "cat", "/proc/net/dev")
	output, err := cmd.Output()
	if err != nil {
		return nil
	}

	text := string(output)
	var rx, tx uint64

	// 解析 /proc/net/dev 格式:
	// Inter-|   Receive                                                |  Transmit
	//  face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
	//  wlan0: 12345678 12345    0    0    0     0          0         0  98765432 54321    0    0    0     0       0          0

	// 匹配所有网络接口（排除 lo 和 dummy 接口）
	re := regexp.MustCompile(`\s*(\w+):\s*(\d+)\s+\d+\s+\d+\s+\d+\s+\d+\s+\d+\s+\d+\s+\d+\s+(\d+)`)
	for _, matches := range re.FindAllStringSubmatch(text, -1) {
		if len(matches) >= 4 {
			iface := matches[1]
			// 排除 loopback 和 dummy 接口
			if iface == "lo" || strings.HasPrefix(iface, "dummy") {
				continue
			}
			r, _ := strconv.ParseUint(matches[2], 10, 64)
			t, _ := strconv.ParseUint(matches[3], 10, 64)
			rx += r
			tx += t
		}
	}

	return &netStats{RxBytes: rx, TxBytes: tx}
}

// ListProcesses 列出设备上的进程
func (c *Collector) ListProcesses() ([]Process, error) {
	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "ps", "-A")
	output, err := cmd.Output()
	if err != nil {
		// 如果 ps -A 不支持，尝试 ps
		cmd = exec.Command("adb", "-s", c.deviceID, "shell", "ps")
		output, err = cmd.Output()
		if err != nil {
			return nil, err
		}
	}

	// 获取前台应用
	foregroundPkg, _ := c.GetForegroundApp()

	var foregroundProcesses []Process
	var otherProcesses []Process

	scanner := bufio.NewScanner(strings.NewReader(string(output)))
	for scanner.Scan() {
		line := scanner.Text()
		// 跳过标题行
		if strings.HasPrefix(line, "USER") || strings.TrimSpace(line) == "" {
			continue
		}
		parts := strings.Fields(line)
		// PID 至少是第2列，NAME 是最后一列
		// 格式: USER PID PPID VSZ RSS WCHAN ADDR S NAME
		if len(parts) >= 2 {
			// PID 是第二个字段
			pid := parts[1]
			// 检查 PID 是否是数字
			if _, err := strconv.Atoi(pid); err != nil {
				continue
			}
			// 进程名是最后一个字段
			name := parts[len(parts)-1]
			// 去除可能的前缀方括号 [kernel] -> kernel
			name = strings.Trim(name, "[]")

			proc := Process{
				PID:  pid,
				Name: name,
			}
			// 判断是否前台应用
			if foregroundPkg != "" && strings.Contains(name, foregroundPkg) {
				proc.IsForeground = true
				foregroundProcesses = append(foregroundProcesses, proc)
			} else {
				otherProcesses = append(otherProcesses, proc)
			}
		}
	}

	// 前台进程放最前面
	return append(foregroundProcesses, otherProcesses...), nil
}

// Process 进程信息
type Process struct {
	PID          string
	Name         string
	IsForeground bool // 是否前台应用
}

// GetForegroundApp 获取前台应用包名
func (c *Collector) GetForegroundApp() (string, error) {
	// 使用 dumpsys activity 获取前台应用
	cmd := exec.Command("adb", "-s", c.deviceID, "shell", "dumpsys", "activity", "activities")
	output, err := cmd.Output()
	if err != nil {
		return "", err
	}

	lines := strings.Split(string(output), "\n")
	for _, line := range lines {
		// 查找 VisibleActivityProcess 行，格式如:
		// VisibleActivityProcess:[ ProcessRecord{xxx 29001:tv.danmaku.bili/u0a298}]
		if strings.Contains(line, "VisibleActivityProcess:") {
			// 提取冒号后面的包名
			if idx := strings.Index(line, ":"); idx > 0 {
				sub := line[idx+1:]
				// 格式是 ProcessRecord{...包名/u0...}
				if start := strings.Index(sub, ":"); start > 0 {
					sub = sub[start+1:]
					if end := strings.Index(sub, "/"); end > 0 {
						return sub[:end], nil
					}
				}
			}
		}
	}
	return "", nil
}
