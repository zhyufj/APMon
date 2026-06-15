package ui

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"perfdog-lite/adb"
)

//go:embed template/*
var assets embed.FS

// App 应用程序
type App struct {
	collector *adb.Collector
	metrics   adb.Metrics
	mu        sync.RWMutex
	data      []adb.Metrics
	running   bool
	startTime time.Time
	exitCh    chan struct{}
	server    *http.Server
}

// NewApp 创建应用
func NewApp(collector *adb.Collector) *App {
	return &App{
		collector: collector,
		data:      make([]adb.Metrics, 0),
		exitCh:    make(chan struct{}),
	}
}

// Run 启动应用
func (a *App) Run() error {
	// 启动本地HTTP服务器提供界面
	go a.startHTTPServer()

	// 打开浏览器
	return a.showWindow()
}

func (a *App) startHTTPServer() {
	mux := http.NewServeMux()
	mux.HandleFunc("/", a.handleIndex)
	mux.HandleFunc("/api/metrics", a.handleMetrics)
	mux.HandleFunc("/api/start", a.handleStart)
	mux.HandleFunc("/api/stop", a.handleStop)
	mux.HandleFunc("/api/devices", a.handleDevices)
	mux.HandleFunc("/api/processes", a.handleProcesses)
	mux.HandleFunc("/api/select-process", a.handleSelectProcess)
	mux.HandleFunc("/api/export", a.handleExport)
	mux.HandleFunc("/api/exit", a.handleExit)

	a.server = &http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	log.Printf("界面服务启动: http://localhost:8080")
	if err := a.server.ListenAndServe(); err != http.ErrServerClosed {
		log.Printf("HTTP服务错误: %v", err)
	}
}

func (a *App) handleIndex(w http.ResponseWriter, r *http.Request) {
	html, err := assets.ReadFile("template/index.html")
	if err != nil {
		http.Error(w, "界面加载失败", 500)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(html)
}

func (a *App) handleDevices(w http.ResponseWriter, r *http.Request) {
	devices, err := a.collector.ListDevices()
	if err != nil {
		a.json(w, nil, err)
		return
	}
	a.json(w, devices, nil)
}

func (a *App) handleProcesses(w http.ResponseWriter, r *http.Request) {
	processes, err := a.collector.ListProcesses()
	if err != nil {
		a.json(w, nil, err)
		return
	}
	a.json(w, processes, nil)
}

func (a *App) handleSelectProcess(w http.ResponseWriter, r *http.Request) {
	pid := r.URL.Query().Get("pid")
	name := r.URL.Query().Get("name")
	a.collector.SetProcess(pid)
	a.collector.SetProcessName(name)
	a.json(w, map[string]string{"pid": pid, "name": name}, nil)
}

func (a *App) handleStart(w http.ResponseWriter, r *http.Request) {
	if a.running {
		a.json(w, nil, fmt.Errorf("已经在运行中"))
		return
	}

	a.running = true
	a.startTime = time.Now()
	a.data = make([]adb.Metrics, 0)

	a.collector.Start(func(m adb.Metrics) {
		a.mu.Lock()
		a.metrics = m
		a.data = append(a.data, m)
		a.mu.Unlock()
	})

	a.json(w, map[string]interface{}{
		"running":   true,
		"startTime": a.startTime,
	}, nil)
}

func (a *App) handleStop(w http.ResponseWriter, r *http.Request) {
	if !a.running {
		a.json(w, nil, fmt.Errorf("未在运行"))
		return
	}

	a.collector.Stop()
	a.running = false

	// 计算统计数据
	stats := a.calculateStats()

	a.json(w, map[string]interface{}{
		"running":     false,
		"duration":    time.Since(a.startTime).Seconds(),
		"sampleCount": len(a.data),
		"stats":       stats,
	}, nil)
}

func (a *App) handleMetrics(w http.ResponseWriter, r *http.Request) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	duration := 0.0
	if a.running {
		duration = time.Since(a.startTime).Seconds()
	}

	stats := a.calculateStats()

	a.json(w, map[string]interface{}{
		"current":     a.metrics,
		"running":     a.running,
		"duration":    duration,
		"sampleCount": len(a.data),
		"stats":       stats,
	}, nil)
}

func (a *App) handleExport(w http.ResponseWriter, r *http.Request) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	// 生成HTML报告
	html, err := a.generateReportHTML()
	if err != nil {
		a.json(w, nil, err)
		return
	}

	// 保存到文件
	// 保存到当前项目目录
	wd, _ := os.Getwd()
	reportPath := filepath.Join(wd, "apmon_report.html")
	if err := os.WriteFile(reportPath, []byte(html), 0644); err != nil {
		a.json(w, nil, err)
		return
	}

	a.json(w, map[string]string{"path": reportPath}, nil)
}

func (a *App) calculateStats() map[string]interface{} {
	if len(a.data) == 0 {
		return nil
	}

	var cpuSum, memSum, fpsSum, frameTimeSum, socSum, cpuFreqSum float64
	var cpuMax, memMax, fpsMax, fpsMin, socMax, cpuFreqMax float64 = 0, 0, 0, 999, 0, 0
	var networkRxSum, networkTxSum float64
	var jankTotal, bigJankTotal int
	var lastStutter float64

	for _, m := range a.data {
		cpuSum += m.CPU
		memSum += m.MemoryPercent
		fpsSum += m.FPS
		frameTimeSum += m.FrameTime
		socSum += m.SOCTemp
		cpuFreqSum += m.CPUFreq
		networkRxSum += m.NetworkRx
		networkTxSum += m.NetworkTx
		jankTotal += m.Jank
		bigJankTotal += m.BigJank

		if m.CPU > cpuMax { cpuMax = m.CPU }
		if m.MemoryPercent > memMax { memMax = m.MemoryPercent }
		if m.FPS > fpsMax { fpsMax = m.FPS }
		if m.FPS < fpsMin { fpsMin = m.FPS }
		if m.SOCTemp > socMax { socMax = m.SOCTemp }
		if m.CPUFreq > cpuFreqMax { cpuFreqMax = m.CPUFreq }
	}
	lastStutter = a.data[len(a.data)-1].Stutter

	count := float64(len(a.data))
	return map[string]interface{}{
		"cpuAvg":       cpuSum / count,
		"cpuMax":       cpuMax,
		"memAvg":       memSum / count,
		"memMax":       memMax,
		"fpsAvg":       fpsSum / count,
		"fpsMax":       fpsMax,
		"fpsMin":       fpsMin,
		"frameTimeAvg": frameTimeSum / count,
		"jankTotal":    jankTotal,
		"bigJankTotal": bigJankTotal,
		"stutter":      lastStutter,
		"socAvg":       socSum / count,
		"socMax":       socMax,
		"cpuFreqAvg":   cpuFreqSum / count,
		"cpuFreqMax":   cpuFreqMax,
		"networkRx":    networkRxSum / 1024,
		"networkTx":    networkTxSum / 1024,
	}
}

func (a *App) generateReportHTML() (string, error) {
	stats := a.calculateStats()
	if stats == nil {
		return "", fmt.Errorf("无测试数据")
	}

	cpuAvg := stats["cpuAvg"].(float64)
	cpuMax := stats["cpuMax"].(float64)
	memAvg := stats["memAvg"].(float64)
	fpsAvg := stats["fpsAvg"].(float64)
	jankTotal := stats["jankTotal"].(int)
	stutterVal := stats["stutter"].(float64)
	stutterClass := a.getValueClass(stutterVal, 5, 10)
	socAvg := stats["socAvg"].(float64)
	socMax := stats["socMax"].(float64)
	cpuFreqAvg := stats["cpuFreqAvg"].(float64)
	_ = stats["cpuFreqMax"].(float64) // reserved for future use

	cpuAvgClass := a.getValueClass(cpuAvg, 50, 80)
	cpuMaxClass := a.getValueClass(cpuMax, 50, 80)
	memAvgClass := a.getValueClass(memAvg, 60, 85)
	fpsAvgClass := a.getValueClass(fpsAvg, 30, 50)
	socAvgClass := a.getValueClass(socAvg, 60, 75)

	// 告警
	alerts := ""
	if cpuMax > 90 {
		alerts += `<div class="alert">⚠️ 检测到CPU峰值超过90%，可能存在性能问题</div>`
	}
	if fpsAvg < 30 {
		alerts += `<div class="alert">⚠️ 平均FPS低于30，画面可能出现卡顿</div>`
	}
	if memAvg > 85 {
		alerts += `<div class="alert">⚠️ 内存使用率持续偏高，可能存在内存泄漏</div>`
	}

	// 统计卡片
	statsCards := fmt.Sprintf(`
            <div class="stat-card %s"><div class="stat-value">%.1f%%</div><div class="stat-label">CPU平均</div></div>
            <div class="stat-card %s"><div class="stat-value">%.1f%%</div><div class="stat-label">CPU峰值</div></div>
            <div class="stat-card %s"><div class="stat-value">%.1f%%</div><div class="stat-label">内存平均</div></div>
            <div class="stat-card %s"><div class="stat-value">%.0f</div><div class="stat-label">FPS平均</div></div>
            <div class="stat-card %s"><div class="stat-value">%d</div><div class="stat-label">Jank次数</div></div>
            <div class="stat-card %s"><div class="stat-value">%.1f%%</div><div class="stat-label">卡顿率</div></div>
            <div class="stat-card %s"><div class="stat-value">%.0f°C</div><div class="stat-label">SOC平均</div></div>
            <div class="stat-card %s"><div class="stat-value">%.0f°C</div><div class="stat-label">SOC峰值</div></div>
            <div class="stat-card %s"><div class="stat-value">%.0f MHz</div><div class="stat-label">CPU频率</div></div>`,
		cpuAvgClass, cpuAvg, cpuMaxClass, cpuMax,
		memAvgClass, memAvg, fpsAvgClass, fpsAvg,
		a.getValueClass(float64(jankTotal), 10, 20), jankTotal,
		stutterClass, stutterVal,
		socAvgClass, socAvg, a.getValueClass(socMax, 70, 85), socMax,
			a.getValueClassInvert(cpuFreqAvg, 1500, 800, true), cpuFreqAvg,
	)

	// 数据行
	var rows string
	for i, m := range a.data {
		timeStr := time.UnixMilli(m.Timestamp).Format("15:04:05")
		cpuClass := a.getValueClass(m.CPU, 50, 80)
		memClass := a.getValueClass(m.MemoryPercent, 60, 85)
		fpsClass := a.getValueClass(m.FPS, 30, 50)
		socStr := fmt.Sprintf("%.0f°C", m.SOCTemp)
		netStr := fmt.Sprintf("↑%.1f ↓%.1f KB/s", m.NetworkTx, m.NetworkRx)

		row := fmt.Sprintf(`<tr>
	            <td>%s</td>
	            <td class="%s">%.1f%%</td>
	            <td class="%s">%.1f%%</td>
	            <td class="%s">%.1f</td>
	            <td>%.1fms</td>
	            <td>%d</td>
	            <td>%s</td>
	            <td>%.0f MHz</td>
	            <td>%.0f MHz</td>
	            <td>%s</td>
	        </tr>`, timeStr, cpuClass, m.CPU, memClass, m.MemoryPercent, fpsClass, m.FPS, m.FrameTime, m.Jank, socStr, m.CPUFreq, netStr)

		if i < 100 {
			rows += row
		}
	}

	html := fmt.Sprintf(`<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>APMon 测试报告</title>
    <style>
        body{font-family:Arial,sans-serif;margin:40px;background:#f5f5f5}
        .container{max-width:1100px;margin:0 auto;background:white;padding:30px;border-radius:8px}
        h1{color:#333;border-bottom:2px solid #4f9dff;padding-bottom:10px}
        .meta{color:#666;margin-bottom:30px}
        .stats{display:grid;grid-template-columns:repeat(4,1fr);gap:15px;margin-bottom:30px}
        .stat-card{background:#f8f9fa;padding:20px;border-radius:8px;text-align:center}
        .stat-card.warning{background:#fff3cd}
        .stat-card.danger{background:#f8d7da}
        .stat-value{font-size:28px;font-weight:bold;color:#333}
        .stat-label{color:#666;font-size:14px;margin-top:5px}
        th,td{padding:12px;text-align:left;border-bottom:1px solid #ddd}
        th{background:#4f9dff;color:white}
        .normal{color:#28a745}.warning{color:#ffc107}.danger{color:#dc3545}
        .alert{background:#f8d7da;padding:15px;border-radius:4px;margin:15px 0}
    </style>
</head>
<body>
    <div class="container">
        <h1>APMon 测试报告</h1>
        <div class="meta">
            <p>测试时间: %s</p>
            <p>测试时长: %.0f 秒</p>\n            <p>采样次数: %d</p>
        </div>
        <div class="stats">%s</div>
        %s
        <table>
            <tr><th>时间</th><th>CPU</th><th>内存</th><th>FPS</th><th>帧时间</th><th>Jank</th><th>SOC温度</th><th>CPU频率</th><th>网络</th></tr>
            %s
        </table>
    </div>
</body>
</html>`,
		time.Now().Format("2006-01-02 15:04:05"),
		time.Since(a.startTime).Seconds(),
		len(a.data),
		statsCards,
		alerts,
		rows,
	)

	return html, nil
}

func (a *App) getValueClass(value float64, warn, danger float64) string {
	return a.getValueClassInvert(value, warn, danger, false)
}

func (a *App) getValueClassInvert(value float64, warn, danger float64, invert bool) string {
	if invert {
		if value <= danger { return "danger" }
		if value <= warn { return "warning" }
		return "normal"
	}
	if value >= danger { return "danger" }
	if value >= warn { return "warning" }
	return "normal"
}

func (a *App) handleExit(w http.ResponseWriter, r *http.Request) {
	a.json(w, map[string]string{"status": "exiting"}, nil)
	go func() {
		// 1. 停止监控（如果正在运行）
		if a.running {
			a.collector.Stop()
			a.running = false
		}

		// 2. 优雅关闭 HTTP 服务器
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if a.server != nil {
			a.server.Shutdown(ctx)
		}

		// 3. 通知主线程退出
		close(a.exitCh)
	}()
}

func (a *App) showWindow() error {
	openURL("http://localhost:8080")

	// 等待退出信号（来自 handleExit 或浏览器关闭标签页）
	<-a.exitCh
	log.Println("程序退出")
	return nil
}

func openURL(url string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("cmd", "/c", "start", url)
	case "darwin":
		cmd = exec.Command("open", url)
	default:
		cmd = exec.Command("xdg-open", url)
	}
	cmd.Start()
}

func (a *App) json(w http.ResponseWriter, data interface{}, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		fmt.Fprintf(w, `{"error": "%v"}`, err)
		return
	}
	jsonBytes, _ := json.Marshal(data)
	w.Write(jsonBytes)
}
