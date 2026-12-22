// Package pgwire speaks the PostgreSQL v3 wire protocol (simple query flow),
// so psql and most Postgres drivers can connect to chakreDB.
package pgwire

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"chakredb/internal/cluster"
	"chakredb/internal/sql"
)

const (
	protocolV3    = 196608
	sslRequest    = 80877103
	gssEncRequest = 80877104
	cancelRequest = 80877102
)

// Type OIDs from pg_type.
const (
	oidBool   = 16
	oidInt8   = 20
	oidText   = 25
	oidFloat8 = 701
)

type Server struct {
	node   *cluster.Node
	log    *log.Logger
	nextID atomic.Int32
}

func NewServer(n *cluster.Node, logger *log.Logger) *Server {
	return &Server{node: n, log: logger}
}

func (s *Server) Serve(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		go func() {
			defer conn.Close()
			if err := s.handle(conn); err != nil && !errors.Is(err, io.EOF) {
				s.log.Printf("pgwire: %s: %v", conn.RemoteAddr(), err)
			}
		}()
	}
}

type conn struct {
	r *bufio.Reader
	w *bufio.Writer
}

func (c *conn) readInt32() (int32, error) {
	var b [4]byte
	_, err := io.ReadFull(c.r, b[:])
	return int32(binary.BigEndian.Uint32(b[:])), err
}

// msg writes one backend message: type byte, length, body.
func (c *conn) msg(typ byte, body []byte) {
	c.w.WriteByte(typ)
	var l [4]byte
	binary.BigEndian.PutUint32(l[:], uint32(len(body)+4))
	c.w.Write(l[:])
	c.w.Write(body)
}

type buf []byte

func (b buf) int16(v int) buf  { return binary.BigEndian.AppendUint16(b, uint16(v)) }
func (b buf) int32(v int) buf  { return binary.BigEndian.AppendUint32(b, uint32(v)) }
func (b buf) str(s string) buf { return append(append(b, s...), 0) }

func (s *Server) handle(nc net.Conn) error {
	c := &conn{r: bufio.NewReader(nc), w: bufio.NewWriter(nc)}
	// Startup: possibly preceded by SSL/GSS negotiation, which we decline.
	var params map[string]string
	for {
		n, err := c.readInt32()
		if err != nil {
			return err
		}
		if n < 8 || n > 1<<16 {
			return fmt.Errorf("bad startup length %d", n)
		}
		body := make([]byte, n-4)
		if _, err := io.ReadFull(c.r, body); err != nil {
			return err
		}
		code := binary.BigEndian.Uint32(body)
		switch code {
		case sslRequest, gssEncRequest:
			nc.Write([]byte{'N'})
			continue
		case cancelRequest:
			return nil
		case protocolV3:
			params = map[string]string{}
			parts := strings.Split(string(body[4:]), "\x00")
			for i := 0; i+1 < len(parts); i += 2 {
				if parts[i] != "" {
					params[parts[i]] = parts[i+1]
				}
			}
		default:
			return fmt.Errorf("unsupported protocol version %d", code)
		}
		break
	}

	c.msg('R', buf{}.int32(0)) // AuthenticationOk
	for k, v := range map[string]string{
		"server_version": "14.0 (chakreDB)", "server_encoding": "UTF8", "client_encoding": "UTF8",
		"DateStyle": "ISO, MDY", "integer_datetimes": "on", "standard_conforming_strings": "on",
		"application_name": params["application_name"],
	} {
		c.msg('S', buf{}.str(k).str(v))
	}
	c.msg('K', buf{}.int32(int(s.nextID.Add(1))).int32(0))
	sess := sql.NewSession(s.node)
	ready := func() {
		status := byte('I')
		if sess.TxnFailed() {
			status = 'E'
		} else if sess.InTxn() {
			status = 'T'
		}
		c.msg('Z', []byte{status})
		c.w.Flush()
	}
	ready()

	extendedErr := false
	for {
		typ, err := c.r.ReadByte()
		if err != nil {
			return err
		}
		n, err := c.readInt32()
		if err != nil {
			return err
		}
		if n < 4 || n > 64<<20 {
			return fmt.Errorf("bad message length %d", n)
		}
		body := make([]byte, n-4)
		if _, err := io.ReadFull(c.r, body); err != nil {
			return err
		}
		switch typ {
		case 'Q':
			s.simpleQuery(c, sess, strings.TrimRight(string(body), "\x00"))
			ready()
		case 'X':
			return nil
		case 'S': // Sync ends an extended-protocol batch
			extendedErr = false
			ready()
		case 'P', 'B', 'D', 'E', 'C', 'H', 'F':
			if !extendedErr {
				sendError(c, "0A000", "extended query protocol is not supported; use the simple query protocol")
				extendedErr = true
			}
			c.w.Flush()
		default:
			sendError(c, "08P01", fmt.Sprintf("unsupported message type %q", typ))
			ready()
		}
	}
}

func (s *Server) simpleQuery(c *conn, sess *sql.Session, q string) {
	if strings.TrimSpace(strings.Trim(q, ";")) == "" {
		c.msg('I', nil) // EmptyQueryResponse
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	results, err := sess.Execute(ctx, q)
	for _, r := range results {
		if r.Columns != nil {
			rd := buf{}.int16(len(r.Columns))
			for i, name := range r.Columns {
				oid, size := oidText, -1
				switch r.Types[i] {
				case sql.TypeInt:
					oid, size = oidInt8, 8
				case sql.TypeFloat:
					oid, size = oidFloat8, 8
				case sql.TypeBool:
					oid, size = oidBool, 1
				}
				rd = rd.str(name).int32(0).int16(0).int32(oid).int16(size).int32(-1).int16(0)
			}
			c.msg('T', rd)
			for _, row := range r.Rows {
				dr := buf{}.int16(len(row))
				for _, v := range row {
					if v == nil {
						dr = dr.int32(-1)
						continue
					}
					text := sql.FormatValue(v)
					if b, ok := v.(bool); ok {
						text = map[bool]string{true: "t", false: "f"}[b]
					}
					dr = append(dr.int32(len(text)), text...)
				}
				c.msg('D', dr)
			}
		}
		c.msg('C', buf{}.str(r.Tag))
	}
	if err != nil {
		code := "XX000"
		msg := err.Error()
		switch {
		case errors.Is(err, cluster.ErrConflict):
			code = "40001" // serialization_failure: clients should retry
		case strings.HasPrefix(msg, "syntax error"):
			code = "42601"
		case strings.Contains(msg, "does not exist"):
			code = "42P01"
		case strings.Contains(msg, "duplicate key"):
			code = "23505"
		case strings.Contains(msg, "not-null"):
			code = "23502"
		case strings.Contains(msg, "transaction is aborted"):
			code = "25P02"
		}
		sendError(c, code, msg)
	}
}

func sendError(c *conn, code, msg string) {
	b := buf{'S'}.str("ERROR")
	b = append(b, 'V')
	b = b.str("ERROR")
	b = append(b, 'C')
	b = b.str(code)
	b = append(b, 'M')
	b = b.str(msg)
	c.msg('E', append(b, 0))
}
