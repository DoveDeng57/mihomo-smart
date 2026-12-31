package outboundgroup

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/smart"
)

func TestShouldUnblockNode(t *testing.T) {
	now := time.Now().Unix()

	tests := []struct {
		name         string
		blockedUntil int64
		want         bool
	}{
		{name: "not blocked", blockedUntil: 0, want: false},
		{name: "block period still active", blockedUntil: now + 60, want: false},
		{name: "block period expired", blockedUntil: now - 1, want: true},
		{name: "block period exactly expired", blockedUntil: now, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state := smart.NodeState{BlockedUntil: tt.blockedUntil}
			if got := shouldUnblockNode(state, now); got != tt.want {
				t.Fatalf("shouldUnblockNode() = %v, want %v", got, tt.want)
			}
		})
	}
}
