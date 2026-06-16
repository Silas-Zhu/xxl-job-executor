# xxl-job-executor

## xxl-job go sdk
兼容 xxl-job v3.4.0

注意：xxl-job v3.x 的 OpenAPI 响应结构已从 `ReturnT.content` 调整为 `Response.data`。短期内本 SDK 会同时返回 `data` 和 `content`，用于兼容 xxl-job 2.4.x；待调用方全部迁移到 3.x 后可移除 `content`。

## demo

```go
package main

import (
	"context"
	"fmt"
	xxl "github.com/Silas-Zhu/xxl-job-executor"
	"github.com/Silas-Zhu/xxl-job-executor/logger"
	"github.com/Silas-Zhu/xxl-job-executor/option"
	"log"
)

func main() {
	client := xxl.NewXxlClient(option.ClientOptions{})
	defer func() {
		client.ExitApplication()
		client.Close()
	}()
	client.RegisterJob("HelloWorld", HelloWorld)
	if err := client.Run(); err != nil {
		log.Println(err)
	}
}

func HelloWorld(ctx context.Context) error {
	for i := 0; i < 100; i++ {
		logger.Info(ctx, fmt.Sprintf("hello world:%d", i))
	}
	return nil
}
```
