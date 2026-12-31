package internal

type Broadcaster interface {
	Broadcast(data []byte)
	Close()
}

type BroadcastChannel struct {
	broadcaster Broadcaster
}

func (bc BroadcastChannel) Write(buf []byte) (int, error) {
	data := make([]byte, len(buf))
	copy(data, buf)
	bc.broadcaster.Broadcast(data)
	return len(buf), nil
}

func (bc BroadcastChannel) Close() {
	bc.broadcaster.Close()
}

func NewBroadcastChannel(broadcaster Broadcaster) BroadcastChannel {
	return BroadcastChannel{
		broadcaster: broadcaster,
	}
}
