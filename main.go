package main

import (
	"log"

	"perfdog-lite/adb"
	"perfdog-lite/ui"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Println("APMon 启动...")
	log.Println("请确保Android设备已通过USB连接并开启调试模式")

	// 初始化ADB
	collector := adb.NewCollector()

	// 检查设备连接
	devices, err := collector.ListDevices()
	if err != nil {
		log.Printf("警告: ADB连接错误: %v", err)
		log.Println("请检查ADB是否正确安装并配置环境变量")
	} else if len(devices) == 0 {
		log.Println("未检测到Android设备，请：")
		log.Println("1. 检查USB连接")
		log.Println("2. 在设备上确认USB调试已开启")
		log.Println("3. 如已连接，尝试重新插拔USB线")
	} else {
		log.Printf("已连接设备: %s", devices[0])
		collector.SetDevice(devices[0])
	}

	// 启动Webview界面
	app := ui.NewApp(collector)
	if err := app.Run(); err != nil {
		log.Fatalf("界面启动失败: %v", err)
	}
}
