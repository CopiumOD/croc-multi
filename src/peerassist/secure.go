package peerassist

import (
	"bytes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/crypt"
	"github.com/schollz/croc/v11/src/pakekey"
)

// relayKeepalive is the frame a croc relay sends to the first member of a
// room while it waits for the second.
var relayKeepalive = []byte{1}

// secureConn is an authenticated, encrypted, ordered message channel over a
// relay connection. Nonces are a direction byte plus a message counter, so a
// reflected, replayed, dropped or reordered frame fails to decrypt.
type secureConn struct {
	c       *comm.Comm
	aead    cipher.AEAD
	sendDir byte
	recvDir byte

	wmu     sync.Mutex
	sendCtr uint64
	recvCtr uint64 // only touched by the single reader goroutine
}

func newSecureConn(c *comm.Comm, key []byte, sendDir, recvDir byte) (*secureConn, error) {
	aead, err := crypt.NewAESGCM(key)
	if err != nil {
		return nil, err
	}
	return &secureConn{c: c, aead: aead, sendDir: sendDir, recvDir: recvDir}, nil
}

func (s *secureConn) nonce(dir byte, ctr uint64) []byte {
	n := make([]byte, s.aead.NonceSize())
	n[0] = dir
	binary.BigEndian.PutUint64(n[len(n)-8:], ctr)
	return n
}

// Send encrypts and writes one message.
func (s *secureConn) Send(plain []byte) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	out := s.aead.Seal(nil, s.nonce(s.sendDir, s.sendCtr), plain, nil)
	s.sendCtr++
	return s.c.Send(out)
}

// Recv reads and decrypts the next message.
func (s *secureConn) Recv() ([]byte, error) {
	for {
		b, err := s.c.Receive()
		if err != nil {
			return nil, err
		}
		if bytes.Equal(b, relayKeepalive) {
			continue
		}
		plain, err := s.aead.Open(b[:0], s.nonce(s.recvDir, s.recvCtr), b, nil)
		if err != nil {
			return nil, errors.New("message failed authentication")
		}
		s.recvCtr++
		return plain, nil
	}
}

func (s *secureConn) Close() { s.c.Close() }

// receiveRaw reads the next non-keepalive frame.
func receiveRaw(c *comm.Comm) ([]byte, error) {
	for {
		b, err := c.Receive()
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(b, relayKeepalive) {
			return b, nil
		}
	}
}

const (
	dirReceiverToSender = 'R'
	dirSenderToReceiver = 'S'
	dirChildToParent    = 'c'
	dirParentToChild    = 'p'
)

// controlHandshakeSender runs the sender side (party B) of the PAKE on a
// connection already paired with a receiver in the code's room.
func controlHandshakeSender(c *comm.Comm, passphrase, room, curve string) (*secureConn, error) {
	aBytes, err := receiveRaw(c)
	if err != nil {
		return nil, err
	}
	b, err := pakekey.Init([]byte(passphrase), 1, curve, pakekey.PurposePeerAssist, room)
	if err != nil {
		return nil, err
	}
	if err = b.Update(aBytes); err != nil {
		return nil, fmt.Errorf("pake: %w", err)
	}
	bBytes := b.Bytes()
	salt := make([]byte, pakekey.SaltSize)
	if _, err = rand.Read(salt); err != nil {
		return nil, err
	}
	if err = c.Send(bBytes); err != nil {
		return nil, err
	}
	if err = c.Send(salt); err != nil {
		return nil, err
	}
	shared, err := b.SessionKey()
	if err != nil {
		return nil, err
	}
	keys, err := pakekey.Derive(shared, pakekey.Context{
		Purpose: pakekey.PurposePeerAssist, Room: room, Curve: curve,
		Initiator: aBytes, Responder: bBytes, Salt: salt,
	})
	if err != nil {
		return nil, err
	}
	confirmA, err := receiveRaw(c)
	if err != nil {
		return nil, err
	}
	if !pakekey.Confirm(keys.ConfirmationA, confirmA) {
		return nil, errors.New("wrong code: key confirmation failed")
	}
	if err = c.Send(keys.ConfirmationB); err != nil {
		return nil, err
	}
	return newSecureConn(c, keys.EncryptionKey, dirSenderToReceiver, dirReceiverToSender)
}

// controlHandshakeReceiver runs the receiver side (party A).
func controlHandshakeReceiver(c *comm.Comm, passphrase, room, curve string) (*secureConn, error) {
	a, err := pakekey.Init([]byte(passphrase), 0, curve, pakekey.PurposePeerAssist, room)
	if err != nil {
		return nil, err
	}
	aBytes := a.Bytes()
	if err = c.Send(aBytes); err != nil {
		return nil, err
	}
	bBytes, err := receiveRaw(c)
	if err != nil {
		return nil, err
	}
	salt, err := receiveRaw(c)
	if err != nil {
		return nil, err
	}
	if err = a.Update(bBytes); err != nil {
		return nil, fmt.Errorf("pake: %w", err)
	}
	shared, err := a.SessionKey()
	if err != nil {
		return nil, err
	}
	keys, err := pakekey.Derive(shared, pakekey.Context{
		Purpose: pakekey.PurposePeerAssist, Room: room, Curve: curve,
		Initiator: aBytes, Responder: bBytes, Salt: salt,
	})
	if err != nil {
		return nil, err
	}
	if err = c.Send(keys.ConfirmationA); err != nil {
		return nil, err
	}
	confirmB, err := receiveRaw(c)
	if err != nil {
		return nil, err
	}
	if !pakekey.Confirm(keys.ConfirmationB, confirmB) {
		return nil, errors.New("wrong code: key confirmation failed")
	}
	return newSecureConn(c, keys.EncryptionKey, dirReceiverToSender, dirSenderToReceiver)
}
