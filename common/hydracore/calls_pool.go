package hydracore

import (
	"context"
	"errors"
	"time"
)

var (
	ErrCallsAuthExpired        = errors.New("vk calls credentials expired or invalid")
	ErrCallsFloodControl       = errors.New("vk calls api rate limited")
	ErrCallsCaptchaRequired    = errors.New("vk calls captcha required")
	ErrCallsPoolBusy           = errors.New("vk calls pool operation already in progress")
	ErrCallsCredentialsMissing = errors.New("vk calls credentials not configured")
	ErrCallsInvalidSlot        = errors.New("vk calls slot out of range")
)

type CallsRoomSlotStatus struct {
	Slot                int       `json:"slot"`
	State               string    `json:"state"`
	JoinLink            string    `json:"join_link,omitempty"`
	JoinToken           string    `json:"join_token,omitempty"`
	CreatedAt           time.Time `json:"created_at,omitempty"`
	LastConnectedAt     time.Time `json:"last_connected_at,omitempty"`
	LastProbeAt         time.Time `json:"last_probe_at,omitempty"`
	LastProbeOutcome    string    `json:"last_probe_outcome,omitempty"`
	ConfirmationPending bool      `json:"confirmation_pending,omitempty"`
	Error               string    `json:"error,omitempty"`
}

type CallsRoomPoolStatus struct {
	Tag         string                `json:"tag,omitempty"`
	State       string                `json:"state"`
	AuthState   string                `json:"auth_state"`
	PoolSize    int                   `json:"pool_size"`
	ActiveCount int                   `json:"active_count"`
	JoinLinks   []string              `json:"join_links"`
	JoinTokens  []string              `json:"join_tokens"`
	UpdatedAt   time.Time             `json:"updated_at,omitempty"`
	LastError   string                `json:"last_error,omitempty"`
	Slots       []CallsRoomSlotStatus `json:"slots"`
}

type CallsPoolManager interface {
	PoolStatus() CallsRoomPoolStatus
	SetPoolCredentials(ctx context.Context, cookieHeader string, validate bool, bootstrap bool) (CallsRoomPoolStatus, error)
	RotatePool(ctx context.Context, slot int) (CallsRoomPoolStatus, error)
}
