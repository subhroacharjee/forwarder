package main

import (
	"flag"
	"fmt"
	"io"
	"net"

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

	// Now we start dial on the target and check if we can connect to it. If we can't connect to the target, we should exit with an error message.
	// If we can connect to the target, we should start listening on the specified listen address and port.
	// When a client connects to the listen address and port, we should accept the connection and start forwarding any bytes received from the client to the target host and port.

	conn, err := net.Dial("tcp", cfg.Target)
	if err != nil {
		fmt.Printf("Error connecting to target %s: %v\n", cfg.Target, err)
		return
	}

	defer conn.Close()
	// If we can connect to the target, we should start listening on the specified listen address and port.
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		fmt.Printf("Error listening on %s: %v\n", cfg.Listen, err)
		return
	}

	defer ln.Close()

	fmt.Printf("Listening on %s and forwarding to %s\n", cfg.Listen, cfg.Target)

	// First we need to accept incoming connections on the listen address and port.
	// Now this client should be added to a broadcast list, and any bytes received from the client should be forwarded to the target host and port.
	// Every client on the broadcast list should receive any bytes received from the target host and port.
	// And in between if target is unreachable we should close the connection to the target and remove all the clients from the broadcast list and close their connections as well, quitting the program with an error message.
	// In case any client disconnects, we should remove it from the broadcast list and close its connection.

	clientManager := internal.NewClientManager(conn)
	bc := internal.NewBroadcastChannel(clientManager)
	done := make(chan struct{})
	go broadcastMessageFromTarget(conn, bc, done)
	go clientManager.RemoveTerminatedClients()
	go clientManager.ListenLoop(ln)

	<-done
	ln.Close()
}
