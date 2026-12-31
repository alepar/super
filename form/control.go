package form

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	controlIDPrefix     = "m-"
	controlIDHexLen     = 16
	controlIDLen        = len(controlIDPrefix) + controlIDHexLen
	controlReqPrefix    = "req-"
	controlAckPrefix    = "ack-"
	controlJSONSuffix   = ".json"
	controlTimestampLen = 19
)

var (
	// ErrNotControlMessageID refuses a string not in "m-<16 lowercase hex>" form.
	ErrNotControlMessageID = errors.New("want m-<16 lowercase hex>")
	// ErrNotControlReqName refuses a string not in "req-<19-digit-unix-nano>-<id>.json" form.
	ErrNotControlReqName = errors.New("want req-<19-digit-unix-nano>-m-<16hex>.json")
	// ErrNotControlAckName refuses a string not in "ack-<id>.json" form.
	ErrNotControlAckName = errors.New("want ack-m-<16hex>.json")
)

// ControlMessageID is the grammar of a supervisor control message identifier:
// "m-" followed by 16 lowercase hexadecimal digits.
type ControlMessageID struct{}

func (ControlMessageID) Name() string { return "control-message-id" }
func (ControlMessageID) Samples() []string {
	return []string{"m-0123456789abcdef", "m-deadbeefcafebabe", "m-0000000000000001"}
}
func (ControlMessageID) Pattern() string { return `^m-[0-9a-f]{16}$` }
func (ControlMessageID) Check(s string) error {
	return CheckControlMessageID(s)
}

// NewControlMessageID formats 8 random bytes as a canonical "m-<16hex>" control message ID.
func NewControlMessageID(rnd [8]byte) string {
	return controlIDPrefix + hex.EncodeToString(rnd[:])
}

// CheckControlMessageID validates that id has the exact form "m-<16 lowercase hex>".
func CheckControlMessageID(id string) error {
	if len(id) != controlIDLen || !strings.HasPrefix(id, controlIDPrefix) {
		return fmt.Errorf("%w: got %q", ErrNotControlMessageID, id)
	}
	for i := len(controlIDPrefix); i < len(id); i++ {
		c := id[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return fmt.Errorf("%w: got %q", ErrNotControlMessageID, id)
		}
	}
	return nil
}

// ControlReqName is the grammar of a supervisor control request filename:
// "req-<19-digit-unix-nano>-<id>.json".
type ControlReqName struct{}

func (ControlReqName) Name() string { return "control-req-name" }
func (ControlReqName) Samples() []string {
	return []string{
		"req-0000000000000000000-m-0123456789abcdef.json",
		"req-1798707600123456789-m-deadbeefcafebabe.json",
	}
}
func (ControlReqName) Pattern() string { return `^req-[0-9]{19}-m-[0-9a-f]{16}\.json$` }
func (ControlReqName) Check(s string) error {
	_, _, err := ParseControlReqName(s)
	return err
}

// FormatControlReqName formats a 19-digit zero-padded Unix nanosecond timestamp
// and control message ID as "req-<19-digit-unix-nano>-<id>.json". Negative
// timestamps are clamped to 0.
func FormatControlReqName(unixNano int64, id string) string {
	if unixNano < 0 {
		unixNano = 0
	}
	return fmt.Sprintf("%s%019d-%s%s", controlReqPrefix, unixNano, id, controlJSONSuffix)
}

// ParseControlReqName parses a supervisor control request filename of the form
// "req-<19-digit-unix-nano>-<id>.json".
func ParseControlReqName(name string) (unixNano int64, id string, err error) {
	body, ok := strings.CutPrefix(name, controlReqPrefix)
	if !ok {
		return 0, "", fmt.Errorf("%w: got %q", ErrNotControlReqName, name)
	}
	body, ok = strings.CutSuffix(body, controlJSONSuffix)
	if !ok {
		return 0, "", fmt.Errorf("%w: got %q", ErrNotControlReqName, name)
	}
	if len(body) != controlTimestampLen+1+controlIDLen || body[controlTimestampLen] != '-' {
		return 0, "", fmt.Errorf("%w: got %q", ErrNotControlReqName, name)
	}
	tsRaw := body[:controlTimestampLen]
	for i := 0; i < len(tsRaw); i++ {
		if tsRaw[i] < '0' || tsRaw[i] > '9' {
			return 0, "", fmt.Errorf("%w: got %q", ErrNotControlReqName, name)
		}
	}
	ts, parseErr := strconv.ParseInt(tsRaw, 10, 64)
	if parseErr != nil || ts < 0 {
		return 0, "", fmt.Errorf("%w: got %q", ErrNotControlReqName, name)
	}
	msgID := body[controlTimestampLen+1:]
	if err := CheckControlMessageID(msgID); err != nil {
		return 0, "", fmt.Errorf("%w: %v", ErrNotControlReqName, err)
	}
	return ts, msgID, nil
}

// ControlAckName is the grammar of a supervisor control acknowledgement filename:
// "ack-<id>.json".
type ControlAckName struct{}

func (ControlAckName) Name() string { return "control-ack-name" }
func (ControlAckName) Samples() []string {
	return []string{
		"ack-m-0123456789abcdef.json",
		"ack-m-deadbeefcafebabe.json",
	}
}
func (ControlAckName) Pattern() string { return `^ack-m-[0-9a-f]{16}\.json$` }
func (ControlAckName) Check(s string) error {
	_, err := ParseControlAckName(s)
	return err
}

// FormatControlAckName formats id as "ack-<id>.json".
func FormatControlAckName(id string) string {
	return controlAckPrefix + id + controlJSONSuffix
}

// ParseControlAckName parses a supervisor control acknowledgement filename of
// the form "ack-<id>.json".
func ParseControlAckName(name string) (id string, err error) {
	body, ok := strings.CutPrefix(name, controlAckPrefix)
	if !ok {
		return "", fmt.Errorf("%w: got %q", ErrNotControlAckName, name)
	}
	body, ok = strings.CutSuffix(body, controlJSONSuffix)
	if !ok {
		return "", fmt.Errorf("%w: got %q", ErrNotControlAckName, name)
	}
	if err := CheckControlMessageID(body); err != nil {
		return "", fmt.Errorf("%w: %v", ErrNotControlAckName, err)
	}
	return body, nil
}

func init() {
	Register[ControlMessageID]()
	Register[ControlReqName]()
	Register[ControlAckName]()
}
