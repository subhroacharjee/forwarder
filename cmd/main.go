package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	"github.com/subhroacharjee/forwarder/internal"
)

func broadcastMessageFromTarget(conn net.Conn, bc internal.BroadcastChannel, done chan struct{}) {
	for {
		// The issue with io.Copy is the when the target connection is closed, the buffer still stay alive and there is no way of knowing that the target connection is closed.
		// Need to find a way to detect that the target connection is closed and then close the broadcast channel and exit the loop.
		_, err := io.Copy(bc, conn)
		if err != nil {
			fmt.Printf("error copying from target to broadcast channel: %v \n", err)
			bc.Close()
			close(done)
			return

		}
	}

}

func main() {
	// first we need to accept parameters from the command line
	// -listen <lhost:lport> -target <thost:tport>
	// we need to start listening on the specified host and port, and then forward any incoming connections to the target host and port.
	// All the bytes received from the client joining should be forwarded to the target host and port.

	// So first we try to parse the command line arguments and get the listen and target parameters.
	cfg := internal.ForwarderConfig{}
	flag.StringVar(&cfg.Listen, "listen", "", "Listen address (host:port)")
	flag.StringVar(&cfg.Target, "target", "", "Target address (host:port)")
	flag.Parse()

	if cfg.Listen == "" || cfg.Target == "" {
		fmt.Println("Usage: -listen <lhost:lport> -target <thost:tport>")
		return
	}

	// If we can connect to the target, we should start listening on the specified listen address and port.
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		fmt.Printf("Error listening on %s: %v\n", cfg.Listen, err)
		return
	}

	defer ln.Close()

	// for each incoming connection, we should create a new goroutine to handle the connection and forward the bytes to the target host and port.
	for id := 1; ; id++ {
		client, err := ln.Accept()
		if err != nil {
			fmt.Printf("Error accepting connection: %v\n", err)
			continue
		}

		go handle(id, client, cfg.Target)
	}
}

// handle handles the incoming connection and forwards the bytes to the target host and port.
// It also forwards the bytes received from the target host and port back to the client.
// It uses io.Copy to copy the bytes from the client to the target and from the target to the client.
// It also uses a wait group to wait for both the copy operations to finish before closing the connections.
// It creates a new dial connection with the target to isolate the target connection from the client connection.
//
//	This is important because if we use the same connection for both directions, we will have a deadlock situation where both connections are waiting for each other to finish.
func handle(id int, clientConn net.Conn, target string) {
	defer clientConn.Close()

	targetConn, err := net.DialTimeout("tcp", target, 5*time.Second)
	if err != nil {
		fmt.Printf("conn %d: error connecting to target %s: %v", id, target, err)
		return
	}
	defer targetConn.Close()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		n := pipe(id, targetConn, clientConn)
		fmt.Printf("conn %d: copied %d bytes from client to target", id, n)
	}()

	go func() {
		defer wg.Done()
		n := pipe(id, clientConn, targetConn)
		fmt.Printf("conn %d: copied %d bytes from target to client", id, n)
	}()
	wg.Wait()
	fmt.Println("connection is now closed for client", clientConn.RemoteAddr())
}

func pipe(id int, dst, src net.Conn) int64 {
	n, err := io.Copy(dst, src)
	if err != nil {
		log.Printf("conn %d: %v", id, err)
		// Something broke, so close both to unblock the other copy.
		dst.Close()
		src.Close()
		return n
	}
	// Clean EOF: tell dst we are done sending, but keep reading from it.
	if tcp, ok := dst.(*net.TCPConn); ok {
		tcp.CloseWrite()
	}
	return n
}
