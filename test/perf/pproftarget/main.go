// Minimal pprof target for testing test/perf/profile.py without a full obsd
// stack. Run: go run ./test/perf/pproftarget
package main

import (
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof"
	"time"
)

func main() {
	go func() {
		for {
			_ = fmt.Sprint(time.Now().UnixNano()) // some CPU to sample
			time.Sleep(5 * time.Millisecond)
		}
	}()
	log.Println("pprof on 127.0.0.1:16060")
	log.Fatal(http.ListenAndServe("127.0.0.1:16060", nil))
}
