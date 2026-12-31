package internal

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

// Client represents a connected client with an ID and a connection.
type Client struct {
	ID           int
	ClientConn   net.Conn
	isTerminated bool
}

func (c *Client) Close() {
	c.ClientConn.Close()
}

func (c *Client) Send(msg []byte) error {
	_, err := c.ClientConn.Write(msg)
	c.isTerminated = err != nil
	return err
}

func NewClient(id int, conn net.Conn) *Client {
	return &Client{
		ID:         id,
		ClientConn: conn,
	}
}

func (c *Client) Receive(dst io.Writer) error {
	n, err := io.Copy(dst, c.ClientConn)
	if err != nil {
		return err
	}
	if n == 0 {
		return io.EOF
	}
	return nil
}

// ClientManager manages multiple clients and provides methods to add, remove, and broadcast messages to them.
type ClientManager struct {
	target       net.Conn
	Clients      map[int]*Client
	mu           sync.Mutex
	isTerminated bool
}

func NewClientManager(target net.Conn) *ClientManager {
	return &ClientManager{
		target:  target,
		Clients: make(map[int]*Client),
	}
}

func (cm *ClientManager) AddClient(client *Client) {
	fmt.Println("Client connected", client.ClientConn.RemoteAddr())
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.Clients[client.ID] = client
	go func() {
		target := cm.target
		for {
			if err := client.Receive(target); err != nil {
				fmt.Printf("Error occured %v \n", err)
				client.isTerminated = true
				return
			}
		}
	}()
}

func (cm *ClientManager) RemoveClient(clientID int) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.Clients[clientID].Close()
	delete(cm.Clients, clientID)
}

func (cm *ClientManager) Broadcast(msg []byte) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	for _, client := range cm.Clients {
		if err := client.Send(msg); err != nil {
			client.Close()
			delete(cm.Clients, client.ID)
		}
	}
}

func (cm *ClientManager) RemoveTerminatedClients() {
	for {
		cm.mu.Lock()
		if cm.isTerminated {
			fmt.Println("ClientManager is terminated, exiting RemoveTerminatedClients loop")
			cm.mu.Unlock()
			return
		}
		for id, client := range cm.Clients {
			if client.isTerminated {
				clientName := client.ClientConn.RemoteAddr().String()
				client.Close()
				delete(cm.Clients, id)
				fmt.Printf("Client %s is terminated, removing from broadcast list\n", clientName)
			}
		}
		cm.mu.Unlock()
		time.Sleep(time.Microsecond * 5)
	}
}

func (cm *ClientManager) Close() {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.isTerminated = true
	for _, client := range cm.Clients {
		client.Close()
	}
	cm.Clients = make(map[int]*Client)
	fmt.Println("ClientManager is terminated, all clients closed")
}

func (cm *ClientManager) IsTerminated() bool {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.isTerminated
}

func (cm *ClientManager) ListenLoop(ln net.Listener) {
	for {
		clientConn, err := ln.Accept()
		if err != nil {
			fmt.Printf("Error accepting connection: %v\n", err)
			if errors.Is(err, net.ErrClosed) {
				fmt.Println("Listener is closed, exiting ListenLoop")
				return
			}
		}
		clientID := len(cm.Clients) + 1
		client := NewClient(clientID, clientConn)
		cm.AddClient(client)
	}
}
