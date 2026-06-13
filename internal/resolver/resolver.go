package resolver

import (
	"encoding/hex"
	"net/netip"
)

const LabelKey = "udprouter.es3n1n.io/instance-id"

type Resolver interface {
	Resolve(id [16]byte) (netip.AddrPort, bool)
}

func decodeID(s string) ([16]byte, bool) {
	var id [16]byte
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(id) {
		return id, false
	}
	copy(id[:], b)
	return id, true
}
