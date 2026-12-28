package mtproxy

import (
	"encoding/binary"
	"errors"
)

const (
	webHeaderSize          = 8
	webMaxPayload          = 1024 * 1024
	webMaxBatchFrames      = 4096
	webInitialStreamWindow = 4 * 1024 * 1024
	webMaxPingPayload      = 64
	webDataFrameSize       = 64 * 1024
	webWindowFlushBytes    = 64 * 1024
	webMaxStreamID         = 0x00FFFFFF

	frameOpen          byte = 0x01
	frameData          byte = 0x02
	frameClose         byte = 0x03
	frameWindow        byte = 0x04
	framePing          byte = 0x05
	framePong          byte = 0x06
	frameHello         byte = 0x10
	frameWelcome       byte = 0x11
	frameAuthChallenge byte = 0x12
	frameAuthResponse  byte = 0x13
	frameBye           byte = 0x1f
)

var (
	errWebMalformedFrame = errors.New("mtproxy web: malformed frame")
	errWebProtocol       = errors.New("mtproxy web: protocol error")
)

type webFrame struct {
	kind     byte
	streamID uint32
	payload  []byte
}

func isKnownWebFrameType(kind byte) bool {
	switch kind {
	case frameOpen, frameData, frameClose, frameWindow, framePing, framePong,
		frameHello, frameWelcome, frameAuthChallenge, frameAuthResponse, frameBye:
		return true
	default:
		return false
	}
}

func parseWebFrames(msg []byte) ([]webFrame, error) {
	if len(msg) == 0 {
		return nil, errWebMalformedFrame
	}
	var frames []webFrame
	offset := 0
	for offset < len(msg) {
		if len(msg)-offset < webHeaderSize || len(frames) >= webMaxBatchFrames {
			return nil, errWebMalformedFrame
		}
		kind := msg[offset]
		if !isKnownWebFrameType(kind) {
			return nil, errWebMalformedFrame
		}
		streamID := uint32(msg[offset+1])<<16 | uint32(msg[offset+2])<<8 | uint32(msg[offset+3])
		length := binary.BigEndian.Uint32(msg[offset+4 : offset+8])
		if length > webMaxPayload {
			return nil, errWebMalformedFrame
		}
		total := webHeaderSize + int(length)
		if len(msg)-offset < total {
			return nil, errWebMalformedFrame
		}
		frames = append(frames, webFrame{
			kind:     kind,
			streamID: streamID,
			payload:  msg[offset+webHeaderSize : offset+total],
		})
		offset += total
	}
	if len(frames) == 0 {
		return nil, errWebMalformedFrame
	}
	return frames, nil
}

func encodeWebFrame(kind byte, streamID uint32, payload []byte) []byte {
	out := make([]byte, webHeaderSize+len(payload))
	out[0] = kind
	out[1] = byte((streamID >> 16) & 0xff)
	out[2] = byte((streamID >> 8) & 0xff)
	out[3] = byte(streamID & 0xff)
	binary.BigEndian.PutUint32(out[4:8], uint32(len(payload)))
	copy(out[webHeaderSize:], payload)
	return out
}

func readWindowDelta(payload []byte) (uint32, bool) {
	if len(payload) != 4 {
		return 0, false
	}
	amount := binary.BigEndian.Uint32(payload)
	if amount == 0 {
		return 0, false
	}
	return amount, true
}

func encodeWindowPayload(amount uint32) [4]byte {
	var out [4]byte
	binary.BigEndian.PutUint32(out[:], amount)
	return out
}

func validateClientWebFrameShape(welcomed bool, f webFrame) error {
	if f.streamID == 0 {
		switch f.kind {
		case frameHello:
			if welcomed || len(f.payload) != 1 || f.payload[0] != 1 {
				return errWebProtocol
			}
		case framePong:
			if !welcomed || len(f.payload) > webMaxPingPayload {
				return errWebProtocol
			}
		default:
			return errWebProtocol
		}
		return nil
	}
	switch f.kind {
	case frameOpen, frameClose:
		if len(f.payload) != 0 {
			return errWebProtocol
		}
	case frameData:
		if len(f.payload) == 0 {
			return errWebProtocol
		}
	case frameWindow:
		if _, ok := readWindowDelta(f.payload); !ok {
			return errWebProtocol
		}
	default:
		return errWebProtocol
	}
	return nil
}
