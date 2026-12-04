package terminal

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/1Panel-dev/1Panel/agent/global"
	"github.com/gorilla/websocket"
)

const (
	pingInterval = 30 * time.Second
	pongWait     = 75 * time.Second
	writeWait    = 30 * time.Second
)

var errAttachmentClosed = errors.New("terminal attachment is closed")

type attachment struct {
	sess *Session
	ws   *websocket.Conn

	writeMu             sync.Mutex
	cursor              uint64
	done                chan struct{}
	closeOnce           sync.Once
	revalidateRequested atomic.Bool
}

func (a *attachment) Run() {
	clean := false
	defer func() {
		if r := recover(); r != nil {
			global.LOG.Errorf("panic while receiving terminal websocket message: %v", r)
		}
		a.close(websocket.CloseNormalClosure, "")
		a.sess.detach(a, clean, a.revalidateRequested.Load(), a.cursorOffset())
	}()

	_ = a.ws.SetReadDeadline(time.Now().Add(pongWait))
	a.ws.SetPongHandler(func(string) error {
		return a.ws.SetReadDeadline(time.Now().Add(pongWait))
	})
	go a.pingLoop()
	go a.revalidateLoop()

	for {
		_, wsData, err := a.ws.ReadMessage()
		if err != nil {
			clean = websocket.IsCloseError(err, websocket.CloseNormalClosure)
			return
		}
		_ = a.ws.SetReadDeadline(time.Now().Add(pongWait))

		var msg WsMsg
		if err := json.Unmarshal(wsData, &msg); err != nil {
			global.LOG.Errorf("decode terminal websocket message failed: %v", err)
			continue
		}
		switch msg.Type {
		case WsMsgResize:
			if msg.Cols > 0 && msg.Rows > 0 {
				a.sess.resize(msg.Cols, msg.Rows)
			}
		case WsMsgCmd:
			data, err := base64.StdEncoding.DecodeString(msg.Data)
			if err != nil {
				global.LOG.Errorf("decode terminal command failed: %v", err)
				continue
			}
			a.sess.writeInput(data)
		case WsMsgHeartbeat:
			if err := a.write(wsData); err != nil {
				global.LOG.Errorf("write terminal heartbeat failed: %v", err)
			}
		}
	}
}

func (a *attachment) cursorOffset() uint64 {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	return a.cursor
}

func (a *attachment) revalidateLoop() {
	timer := time.NewTimer(revalidateInterval)
	defer timer.Stop()
	select {
	case <-a.done:
		return
	case <-timer.C:
		a.revalidateRequested.Store(true)
		a.sess.markRevalidation(a, a.cursorOffset())
		a.close(CloseCodeRevalidate, "terminal authorization revalidation required")
	}
}

func (a *attachment) pingLoop() {
	tick := time.NewTicker(pingInterval)
	defer tick.Stop()
	for {
		select {
		case <-a.done:
			return
		case <-tick.C:
			if err := a.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeWait)); err != nil {
				a.close(websocket.CloseInternalServerErr, "ping failed")
				return
			}
		}
	}
}

func (a *attachment) write(data []byte) error {
	a.writeMu.Lock()
	defer a.writeMu.Unlock()
	return a.writeLocked(data)
}

func (a *attachment) writeLocked(data []byte) error {
	select {
	case <-a.done:
		return errAttachmentClosed
	default:
	}
	_ = a.ws.SetWriteDeadline(time.Now().Add(writeWait))
	return a.ws.WriteMessage(websocket.TextMessage, data)
}

func (a *attachment) close(code int, reason string) {
	a.closeOnce.Do(func() {
		defer func() {
			if r := recover(); r != nil {
				global.LOG.Errorf("panic while closing terminal websocket attachment: %v", r)
			}
		}()
		close(a.done)
		sendClose(a.ws, code, reason)
		_ = a.ws.Close()
	})
}
