/*
 * Copyright (C) 2026 EloqData Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package main

import (
	"bufio"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const listSize = 5_000_000

// Seed a fresh key. Each 16-byte value identifies its original rank.
func seed(addr string) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	reader := bufio.NewReader(conn)
	send := func(cmd string, want string) {
		if _, err := fmt.Fprint(conn, cmd); err != nil {
			panic(err)
		}
		reply, err := reader.ReadString('\n')
		if err != nil || reply != want {
			panic(fmt.Sprintf("got %q, want %q: %v", reply, want, err))
		}
	}
	send("*2\r\n$6\r\nEXISTS\r\n$10\r\nlist:point\r\n", ":0\r\n")
	const batch = 1000
	for start := 0; start < listSize; start += batch {
		var cmd strings.Builder
		fmt.Fprintf(&cmd, "*%d\r\n$5\r\nRPUSH\r\n$10\r\nlist:point\r\n", batch+2)
		for i := start; i < start+batch; i++ {
			fmt.Fprintf(&cmd, "$16\r\n%016d\r\n", i)
		}
		send(cmd.String(), ":"+strconv.Itoa(start+batch)+"\r\n")
	}
}

func main() {
	addr := flag.String("addr", "127.0.0.1:6379", "server address")
	mode := flag.String("mode", "disjoint", "seed, disjoint, or hot")
	clients := flag.Int("clients", 16, "concurrent connections")
	count := flag.Int("requests", 32768, "total requests")
	flag.Parse()
	if *mode == "seed" {
		seed(*addr)
		return
	}
	if *mode != "disjoint" && *mode != "hot" {
		panic("mode must be seed, disjoint, or hot")
	}
	if *clients < 1 || listSize / *clients <= 1024 || *count < *clients || *count%*clients != 0 {
		panic("each client needs a nonempty interval and an equal, nonzero request count")
	}

	var ready, done sync.WaitGroup
	ready.Add(*clients)
	done.Add(*clients)
	start := make(chan struct{})
	lat := make([]int64, *count)
	for c := 0; c < *clients; c++ {
		go func(c int) {
			defer done.Done()
			conn, err := net.Dial("tcp", *addr)
			if err != nil {
				panic(err)
			}
			defer conn.Close()
			reader := bufio.NewReader(conn)
			n := *count / *clients
			commands := make([]string, n)
			rng := rand.New(rand.NewSource(int64(1701 + c)))
			for i := range commands {
				pos := 0
				if *mode == "disjoint" {
					pos = c*(listSize / *clients) + rng.Intn(listSize / *clients - 1024)
				}
				rank := fmt.Sprint(pos)
				commands[i] = fmt.Sprintf("*4\r\n$4\r\nLSET\r\n$10\r\nlist:point\r\n$%d\r\n%s\r\n$16\r\n%04x%012x\r\n", len(rank), rank, c, i)
			}
			ready.Done()
			<-start
			for i, cmd := range commands {
				t := time.Now()
				if _, err := fmt.Fprint(conn, cmd); err != nil {
					panic(err)
				}
				reply, err := reader.ReadString('\n')
				if err != nil || reply != "+OK\r\n" {
					panic(fmt.Sprintf("LSET %q: %v", strings.TrimSpace(reply), err))
				}
				lat[c*n+i] = time.Since(t).Nanoseconds()
			}
		}(c)
	}
	ready.Wait()
	begin := time.Now()
	close(start)
	done.Wait()
	end := time.Now()
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	fmt.Printf("%s n=%d qps=%.1f p50_us=%.1f p99_us=%.1f start_ns=%d end_ns=%d\n", *mode, *count, float64(*count)/end.Sub(begin).Seconds(), float64(lat[(*count-1)/2])/1000, float64(lat[(*count*99+99)/100-1])/1000, begin.UnixNano(), end.UnixNano())
}
