// Command mqsim 启动全链路仿真并在结束后打印自测核对报告。
//
// 用法：
//
//	go run ./cmd/mqsim -dir ./run-data            # 完整场景（默认固定种子）
//	go run ./cmd/mqsim -dir ./run-data -seed 42   # 换种子复现另一组随机
//	go run ./cmd/mqsim -web :8080                 # 同时启动监控网页
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"mqsim/internal/sim"
	"mqsim/internal/web"
)

func main() {
	dir := flag.String("dir", "./run-data", "仿真数据目录（外部存储/暂存/日志）")
	seed := flag.Int64("seed", 20261201, "固定随机种子")
	messages := flag.Int("messages", 360, "计划消息条数")
	duration := flag.Duration("duration", 72*time.Hour, "虚拟仿真时长")
	maxLarge := flag.Int64("max-large", 320*1024*1024, "单条消息最大字节")
	webAddr := flag.String("web", "", "启动监控网页，如 :8080")
	keep := flag.Bool("keep", false, "结束后保留磁盘数据（默认清理）")
	flag.Parse()

	if err := os.MkdirAll(*dir, 0o755); err != nil {
		panic(err)
	}
	cfg := sim.DefaultConfig(*dir)
	cfg.Seed = *seed
	cfg.MessageCount = *messages
	cfg.Duration = *duration
	cfg.MaxLargeBytes = *maxLarge

	fmt.Printf("启动仿真：种子=%d 消息=%d 虚拟时长=%s 最大单条=%dMB\n",
		cfg.Seed, cfg.MessageCount, cfg.Duration, cfg.MaxLargeBytes/(1024*1024))
	eng, err := sim.New(cfg)
	if err != nil {
		panic(err)
	}
	eng.Start()

	var srv *web.Server
	if *webAddr != "" {
		srv = web.New(eng, *webAddr)
		go srv.ListenAndServe()
		fmt.Printf("监控网页: http://localhost%s\n", *webAddr)
	}

	eng.Wait()
	report := eng.Verify()
	printReport(report)

	if srv != nil {
		fmt.Println("仿真结束，网页保留 10 分钟供查看 ...")
		time.Sleep(10 * time.Minute)
	}
	if !*keep {
		eng.Cleanup()
	}
	if !report.AllPassed {
		os.Exit(1)
	}
}

func printReport(r *sim.Report) {
	fmt.Println("\n================ 自测核对报告 ================")
	fmt.Printf("种子 %d，虚拟时长 %s\n", r.Seed, r.VirtualDuration)
	for _, c := range r.Checks {
		mark := "PASS"
		if !c.Passed {
			mark = "FAIL"
		}
		fmt.Printf("[%s] %s — %s\n", mark, c.Name, c.Detail)
	}
	fmt.Println("----------------------------------------------")
	fmt.Printf("计划消息 %d，成功发布 %d，发布失败 %d（大 %d / 小 %d）\n",
		r.PlannedMessages, r.PublishedMessages, r.PublishFailures,
		r.LargeMessages, r.SmallMessages)
	fmt.Printf("总 ack %d，总重投 %d（原因 %v），DLQ 剩余 %d\n",
		r.TotalAcks, r.TotalRedelivered, r.RedeliverByReason, r.DLQAtFinish)
	fmt.Printf("取件续租 %d 次，取件超时重投 %d，正文损坏 %d\n",
		r.LeaseExtensions, r.FetchTimeouts, r.Corruptions)
	fmt.Printf("故障注入：存储不可用 %d 次，生产方崩溃 %d 次，消费组重启 %d 次\n",
		r.StorageOutages, r.ProducerCrashes, r.ConsumerRestarts)
	fmt.Println("--- 小消息被大消息拖慢统计（按订阅组）---")
	for _, s := range r.Slowdowns {
		fmt.Printf("  %-7s 小消息 %4d 条，被在途大消息阻塞 %4d 条；"+
			"等待 p50=%dms p95=%dms p99=%dms max=%dms 均值=%dms\n",
			s.Group, s.SmallMessages, s.BlockedByLarge,
			s.P50WaitMS, s.P95WaitMS, s.P99WaitMS, s.MaxWaitMS, s.AvgWaitMS)
	}
	fmt.Println("==============================================")
}
