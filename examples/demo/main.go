// Command demo runs two toy upstreams for trying shadowproxy locally:
//
//   - a primary on :9001 that answers every line with "PRIMARY ACK <line>"
//   - a shadow on :9002 that logs every line and answers "SHADOW ACK <line>"
//
// Connect through the proxy and only the primary's answers come back, while
// this log shows that the shadow received the same lines.
package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"strings"
)

func main() {
	go serve(":9001", "primary")
	serve(":9002", "shadow")
}

func serve(addr, role string) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("%-7s listening on %s", role, addr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Fatal(err)
		}
		go func() {
			defer conn.Close()
			log.Printf("%-7s | connection from %s", role, conn.RemoteAddr())
			sc := bufio.NewScanner(conn)
			for sc.Scan() {
				log.Printf("%-7s | received %q", role, sc.Text())
				fmt.Fprintf(conn, "%s ACK %s\n", strings.ToUpper(role), sc.Text())
			}
			log.Printf("%-7s | connection closed", role)
		}()
	}
}
