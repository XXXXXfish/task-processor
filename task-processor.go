package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strings"
	"sync"
	"time"
)

// 定义常量
const (
	maxConcurrentFiles = 3                       // 最多同时加载 3 个文件
	fileLoadTimeout    = 2500 * time.Millisecond // 单个文件加载超时时间 2.5 秒
	maxFileRetries     = 3                       // 加载失败时重试次数为 3 次
	backoffBaseDelay   = 1000 * time.Millisecond // backoff retry 基础等待时间 1 秒
	progressBarLen     = 40                      // 进度条的长度
)

// 全局变量用于维护和显示状态
var (
	overallStatus    string     // 整体执行状态（进行中、已完成、失败等）
	processedFiles   int        // 已处理（完成或失败）的文件数量
	totalFiles       int        // 文件总数
	processedFilesMu sync.Mutex // 保护 processedFiles 和 totalFiles 的互斥锁
	logMu            sync.Mutex // 保护日志输出，避免并发写入导致混乱
)

func init() {
	// 初始化随机数种子，确保每次运行的随机性不同
	rand.Seed(time.Now().UnixNano())

	// 配置日志输出，添加时间戳
	log.SetOutput(os.Stdout)
	log.SetFlags(log.Ldate | log.Ltime | log.Lshortfile)
}

// customLog 打印详细日志，并处理并发安全
func customLog(format string, a ...interface{}) {
	logMu.Lock()
	// 清除当前进度条和状态行，以确保日志在新行显示
	// \r 将光标移到行首，\033[K (CSI K) 是 ANSI 转义码，用于清除从光标到行尾的内容
	fmt.Print("\r\033[K")
	log.Printf(format, a...)
	logMu.Unlock()

	// 重新绘制进度条和状态（不持有 logMu 锁的情况下调用）
	updateDisplay()
}

// customLogError 打印错误日志
func customLogError(format string, a ...interface{}) {
	customLog("ERROR: "+format, a...)
}

// updateOverallStatus 更新整体执行状态
func updateOverallStatus(status string) {
	overallStatus = status
	updateDisplay()
}

// updateProgressBar 更新进度条显示，接收当前进度和总数作为参数
// 注意：此函数不应自行加锁 processedFilesMu，它假定调用者已提供安全的 current 和 total 值。
func updateProgressBar(current, total int) {
	percent := float64(current) / float64(total)
	filled := int(float64(progressBarLen) * percent)

	// 使用 fmt.Sprintf 构建进度条字符串，并用 \r 回到行首
	// \r\033[K 清除当前行
	bar := fmt.Sprintf("\r\033[K[%s%s] %d/%d (%.2f%%) 状态: %s",
		strings.Repeat("█", filled),
		strings.Repeat(" ", progressBarLen-filled),
		current, total, percent*100, overallStatus)

	fmt.Print(bar)
	// 如果所有文件都已处理，则换行，避免后续输出覆盖进度条
	if current == total {
		fmt.Println()
	}
}

// updateDisplay 统一更新命令行显示（状态和进度条）
func updateDisplay() {
	// 安全地获取当前进度和总数
	processedFilesMu.Lock()
	current := processedFiles
	total := totalFiles
	processedFilesMu.Unlock()

	if total > 0 { // 只有当文件总数已知时才显示进度条
		updateProgressBar(current, total)
	} else {
		// 如果还没有文件列表，只显示状态
		fmt.Printf("\r\033[K状态: %s", overallStatus)
	}
}

// loadConfig 模拟加载配置文件
// 对应 TypeScript 的 async loadConfig(): Promise<string[]>
func loadConfig() ([]string, error) {
	customLog("开始加载配置文件...")
	// 模拟异步操作，耗时 1 秒
	time.Sleep(1 * time.Second)

	// 模拟返回 100 个文件
	files := make([]string, 100)
	for i := 0; i < 100; i++ {
		files[i] = fmt.Sprintf("file_%d.txt", i)
	}
	// 模拟有 5% 的概率加载配置失败
	if rand.Float32() < 0.05 {
		return nil, fmt.Errorf("模拟配置加载失败")
	}

	return files, nil
}

// loadFile 模拟加载文件
// 对应 TypeScript 的 async loadFile(file: string): Promise<void>
func loadFile(file string) error {
	// 模拟随机延迟 1-3 秒
	delay := time.Duration(1+rand.Intn(3)) * time.Second
	time.Sleep(delay)

	// 模拟 10% 的失败率
	if rand.Float32() < 0.1 {
		return fmt.Errorf("模拟文件加载失败")
	}
	return nil
}

// initSystem 模拟系统初始化
// 对应 TypeScript 的 async initSystem(): Promise<void>
func initSystem() error {
	customLog("开始系统初始化...")
	// 模拟异步操作，耗时 1 秒
	time.Sleep(1 * time.Second)

	// 模拟有 5% 的概率初始化失败
	if rand.Float32() < 0.05 {
		fmt.Errorf("模拟系统初始化失败")
		return nil

	}

	return nil
}

// loadFileWithRetryAndTimeout 封装了单个文件的加载逻辑，包含重试和超时
func loadFileWithRetryAndTimeout(file string) error {
	var err error
	for attempt := 1; attempt <= maxFileRetries; attempt++ {
		customLog("尝试加载文件: %s (第 %d 次尝试)", file, attempt)

		// 使用 context 实现超时控制
		ctx, cancel := context.WithTimeout(context.Background(), fileLoadTimeout)

		// 用于接收 loadFile 结果的 channel
		done := make(chan error, 1)
		go func() {
			done <- loadFile(file)
		}()

		select {
		case <-ctx.Done(): // Context 超时或被取消
			cancel() // 确保取消 context
			err = fmt.Errorf("文件加载超时: %s", file)
			customLogError("文件加载失败: %s - %v", file, err)
		case loadErr := <-done: // loadFile goroutine 完成
			cancel() // 确保取消 context
			if loadErr != nil {
				err = fmt.Errorf("文件加载失败: %s - %v", file, loadErr)
				customLogError("文件加载失败: %s - %v", file, err)
			} else {
				customLog("文件加载成功: %s", file)
				return nil // 成功则返回
			}
		}

		if err != nil && attempt < maxFileRetries {
			// 指数退避策略: 1s, 2s, 4s...
			backoffTime := backoffBaseDelay * time.Duration(1<<uint(attempt-1))
			customLog("等待 %v 后重试...", backoffTime)
			time.Sleep(backoffTime)
		}
	}
	// 所有重试都失败了
	return fmt.Errorf("文件加载最终失败: %s 经过 %d 次尝试", file, maxFileRetries)
}

// processFiles 处理文件列表，控制并发
func processFiles(fileList []string) error {
	processedFilesMu.Lock()    // 锁定，以更新 totalFiles
	totalFiles = len(fileList) // 更新文件总数
	processedFiles = 0         // 重置已处理文件计数
	processedFilesMu.Unlock()  // 解锁

	// 用于并发控制的信号量，容量为 maxConcurrentFiles
	sem := make(chan struct{}, maxConcurrentFiles)

	// 用于等待所有goroutine完成
	var wg sync.WaitGroup

	for _, file := range fileList {
		wg.Add(1)
		sem <- struct{}{} // 获取一个并发槽，如果已满则阻塞
		go func(f string) {
			defer wg.Done()
			defer func() {
				<-sem // 释放一个并发槽

				processedFilesMu.Lock() // 锁定，以安全地更新和读取计数器
				processedFiles++
				current := processedFiles // 读取最新值
				total := totalFiles       // 读取最新值
				processedFilesMu.Unlock() // 解锁

				updateProgressBar(current, total) // 调用更新后的进度条函数
			}()

			err := loadFileWithRetryAndTimeout(f)
			if err != nil {
				customLogError("文件 %s 最终处理失败: %v", f, err)
			}
		}(file)
	}

	wg.Wait() // 等待所有文件处理goroutine完成
	customLog("所有文件处理协程已完成.")

	return nil
}

// 主函数，程序的入口点
func main() {
	overallStatus = "进行中：程序启动..."
	updateDisplay()
	customLog("程序启动...")

	// 1. 加载配置文件
	updateOverallStatus("进行中：加载配置...")
	fileList, err := loadConfig()
	if err != nil {
		customLogError("加载配置文件失败: %v", err) // 致命错误，程序退出
		updateOverallStatus("失败")
		os.Exit(1)
	}
	customLog("配置加载成功，获取到文件列表数量: %d", len(fileList))

	// 2. 加载文件 (核心并发处理)
	updateOverallStatus("进行中：加载文件...")
	if err := processFiles(fileList); err != nil {
		customLogError("文件处理失败: %v", err) // 如果 processFiles 内部有致命错误，则退出
		updateOverallStatus("失败")
		os.Exit(1)
	}
	customLog("所有文件处理完毕（包括失败的文件）.")

	// 3. 初始化系统
	updateOverallStatus("进行中：系统初始化...")
	if err := initSystem(); err != nil {
		customLogError("系统初始化失败: %v", err)
		updateOverallStatus("失败")
		os.Exit(1)
	}
	customLog("系统初始化成功.")

	updateOverallStatus("已完成")
	customLog("所有任务成功完成！")
}
