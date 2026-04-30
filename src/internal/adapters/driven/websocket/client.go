package wsadapter

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

type Client struct {
	id       string
	roomID   string
	limit    int
	conn     *websocket.Conn
	send     chan []byte
	ctx      context.Context
	cancel   context.CancelFunc
	once     sync.Once
	closed   chan struct{}
	cfg      Config
	onClose  func(*Client)
	onResync func(*Client)
}

func NewClient(
	id, roomID string,
	limit int,
	conn *websocket.Conn,
	cfg Config,
	onClose func(*Client),
	onResync func(*Client),
) *Client {
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		id:       id,
		roomID:   roomID,
		limit:    limit,
		conn:     conn,
		send:     make(chan []byte, cfg.SendQueueSize),
		ctx:      ctx,
		cancel:   cancel,
		closed:   make(chan struct{}),
		cfg:      cfg,
		onClose:  onClose,
		onResync: onResync,
	}
}

func (c *Client) ID() string     { return c.id }
func (c *Client) RoomID() string { return c.roomID }
func (c *Client) Limit() int     { return c.limit }

func (c *Client) Enqueue(msg []byte) bool {
	select {
	case <-c.closed:
		return false
	case c.send <- msg:
		return true
	default:
		return false
	}
}

func (c *Client) RunReadLoop() error {
	defer c.Close(websocket.StatusNormalClosure, "reader exiting")
	for {
		var payload map[string]any
		err := wsjson.Read(c.ctx, c.conn, &payload)
		if err != nil {
			if websocket.CloseStatus(err) == websocket.StatusNormalClosure || errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		if payload == nil {
			continue
		}
		if tp, _ := payload["type"].(string); tp == "leaderboard.resync" {
			if c.onResync != nil {
				c.onResync(c)
			}
		}
	}
}

func (c *Client) RunWriteLoop(onWriteErr func()) error {
	defer c.Close(websocket.StatusNormalClosure, "writer exiting")
	pingTicker := time.NewTicker(c.cfg.PingInterval)
	defer pingTicker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return nil
		case <-pingTicker.C:
			ctx, cancel := context.WithTimeout(c.ctx, c.cfg.WriteTimeout)
			err := c.conn.Ping(ctx)
			cancel()
			if err != nil {
				if onWriteErr != nil {
					onWriteErr()
				}
				return err
			}
		case msg := <-c.send:
			ctx, cancel := context.WithTimeout(c.ctx, c.cfg.WriteTimeout)
			err := c.conn.Write(ctx, websocket.MessageText, msg)
			cancel()
			if err != nil {
				if onWriteErr != nil {
					onWriteErr()
				}
				return err
			}
		}
	}
}

func (c *Client) Close(code websocket.StatusCode, reason string) {
	c.once.Do(func() {
		c.cancel()
		_ = c.conn.Close(code, reason)
		close(c.closed)
		if c.onClose != nil {
			c.onClose(c)
		}
	})
}
