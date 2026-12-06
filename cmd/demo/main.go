// Command demo runs the example service. The whole lifecycle lives in
// verticle.Run — main is just a thin entrypoint.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/smallnest/matex/internal/app"
	"github.com/smallnest/matex/pkg/core/auth"
	"github.com/smallnest/matex/pkg/core/db"
	"github.com/smallnest/matex/pkg/core/grpcx"
	"github.com/smallnest/matex/pkg/core/kafka"
	"github.com/smallnest/matex/pkg/core/memcache"
	"github.com/smallnest/matex/pkg/core/nacos"
	"github.com/smallnest/matex/pkg/core/redis"
	"github.com/smallnest/matex/pkg/core/rpcx"
	"github.com/smallnest/matex/pkg/core/verticle"
)

func main() {
	conf := flag.String("conf", "", "config file (default configs/config.yaml or $CONFIG_FILE)")
	flag.Parse()

	if err := verticle.Run(context.Background(), &app.DemoService{},
		verticle.WithConf(*conf),
		verticle.With(
			db.Module(),
			redis.Module(),
			memcache.Module(),
			kafka.Module(),
			auth.Module(),
			grpcx.Module(),
			rpcx.Module(),
			nacos.Module(),
		),
	); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}
