package hydractl

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/auth"
	E "github.com/sagernet/sing/common/exceptions"
	badjson "github.com/sagernet/sing/common/json"
)

type vlessUserUpdater interface {
	UpdateUsers([]option.VLESSUser)
}

type trojanUserUpdater interface {
	UpdateUsers([]option.TrojanUser)
}

type vmessUserUpdater interface {
	UpdateUsers([]option.VMessUser)
}

type hysteria2UserUpdater interface {
	UpdateUsers([]option.Hysteria2User)
}

type hysteriaUserUpdater interface {
	UpdateUsers([]option.HysteriaUser)
}

type tuicUserUpdater interface {
	UpdateUsersE([]option.TUICUser) error
}

type anytlsUserUpdater interface {
	UpdateUsers([]option.AnyTLSUser)
}

type trustTunnelUserUpdater interface {
	UpdateUsers([]option.TrustTunnelUser)
}

type mtproxyUserUpdater interface {
	UpdateUsersE([]option.MTProxyUser) error
}

type sshUserUpdater interface {
	UpdateUsers([]option.SSHUser)
}

type snellUserUpdater interface {
	UpdateUsers([]option.SnellUser) error
}

type callUserUpdater interface {
	UpdateUsers([]option.CallUser) error
}

type csqttUserUpdater interface {
	UpdateUsers([]option.CSQTTUser) error
}

type shadowsocksUserUpdater interface {
	UpdateUsers(users []string, uPSKs []string) error
}

type basicAuthUserUpdater interface {
	UpdateUsers([]auth.User)
}

type shadowTLSUserUpdater interface {
	UpdateUsersE([]option.ShadowTLSUser) error
}

type wireguardPeerUpdater interface {
	UpdatePeers([]option.WireGuardPeer) error
}

type usersSyncRequest struct {
	Tag         string          `json:"tag"`
	Users       json.RawMessage `json:"users"`
	Peers       json.RawMessage `json:"peers"`
	KickRemoved *bool           `json:"kick_removed,omitempty"`
}

type usersSyncResponse struct {
	Tag    string `json:"tag"`
	Type   string `json:"type"`
	Synced int    `json:"synced"`
	Kicked int    `json:"kicked"`
}

type basicAuthUserPayload struct {
	Username string `json:"username"`
	Name     string `json:"name"`
	Password string `json:"password"`
}

type syncError struct {
	status int
	err    error
}

func (e *syncError) Error() string {
	return e.err.Error()
}

func decodeSlice[T any](ctx context.Context, raw json.RawMessage) ([]T, error) {
	if len(raw) == 0 {
		return nil, E.New("missing users array")
	}
	var trimmed json.RawMessage
	if err := json.Unmarshal(raw, &trimmed); err != nil {
		return nil, E.Cause(err, "invalid JSON array")
	}
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, E.New("expected JSON array")
	}
	var out []T
	if err := badjson.UnmarshalContext(ctx, trimmed, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func decodeBasicAuthUsers(ctx context.Context, raw json.RawMessage) ([]auth.User, error) {
	payloads, err := decodeSlice[basicAuthUserPayload](ctx, raw)
	if err != nil {
		return nil, err
	}
	users := make([]auth.User, 0, len(payloads))
	for _, p := range payloads {
		username := p.Username
		if username == "" {
			username = p.Name
		}
		users = append(users, auth.User{
			Username: username,
			Password: p.Password,
		})
	}
	return users, nil
}

func (s *Service) syncTarget(ctx context.Context, req usersSyncRequest) (usersSyncResponse, *syncError) {
	if req.Tag == "" {
		return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: E.New("missing tag")}
	}
	var target any
	var targetType string
	if s.inbounds != nil {
		if inbound, found := s.inbounds.Get(req.Tag); found {
			target = inbound
			targetType = inbound.Type()
		}
	}
	if target == nil && s.endpoints != nil {
		if endpoint, found := s.endpoints.Get(req.Tag); found {
			target = endpoint
			targetType = endpoint.Type()
		}
	}
	if target == nil {
		return usersSyncResponse{}, &syncError{status: http.StatusNotFound, err: E.New("inbound or endpoint not found: ", req.Tag)}
	}

	kickRemoved := req.KickRemoved == nil || *req.KickRemoved
	keepUsers := make(map[string]struct{})
	synced := 0

	switch u := target.(type) {
	case wireguardPeerUpdater:
		raw := req.Peers
		if len(raw) == 0 {
			raw = req.Users
		}
		peers, err := decodeSlice[option.WireGuardPeer](ctx, raw)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		if err = u.UpdatePeers(peers); err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		synced = len(peers)
		for _, p := range peers {
			if p.Name != "" {
				keepUsers[p.Name] = struct{}{}
			}
		}
	case vlessUserUpdater:
		users, err := decodeSlice[option.VLESSUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		u.UpdateUsers(users)
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case trojanUserUpdater:
		users, err := decodeSlice[option.TrojanUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		u.UpdateUsers(users)
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case vmessUserUpdater:
		users, err := decodeSlice[option.VMessUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		u.UpdateUsers(users)
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case hysteria2UserUpdater:
		users, err := decodeSlice[option.Hysteria2User](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		u.UpdateUsers(users)
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case hysteriaUserUpdater:
		users, err := decodeSlice[option.HysteriaUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		u.UpdateUsers(users)
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case tuicUserUpdater:
		users, err := decodeSlice[option.TUICUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		if err = u.UpdateUsersE(users); err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case anytlsUserUpdater:
		users, err := decodeSlice[option.AnyTLSUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		u.UpdateUsers(users)
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case trustTunnelUserUpdater:
		users, err := decodeSlice[option.TrustTunnelUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		u.UpdateUsers(users)
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case mtproxyUserUpdater:
		users, err := decodeSlice[option.MTProxyUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		if err = u.UpdateUsersE(users); err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case sshUserUpdater:
		users, err := decodeSlice[option.SSHUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		u.UpdateUsers(users)
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case snellUserUpdater:
		users, err := decodeSlice[option.SnellUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		if err = u.UpdateUsers(users); err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case callUserUpdater:
		users, err := decodeSlice[option.CallUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		if err = u.UpdateUsers(users); err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	case csqttUserUpdater:
		users, err := decodeSlice[option.CSQTTUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		if err = u.UpdateUsers(users); err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		synced = len(users)
		for _, item := range users {
			name := item.Name
			if name == "" {
				name = item.Password
			}
			if name != "" {
				keepUsers[name] = struct{}{}
			}
		}
	case shadowsocksUserUpdater:
		users, err := decodeSlice[option.ShadowsocksUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		names := make([]string, len(users))
		passwords := make([]string, len(users))
		for i, item := range users {
			names[i] = item.Name
			passwords[i] = item.Password
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
		if err = u.UpdateUsers(names, passwords); err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		synced = len(users)
	case basicAuthUserUpdater:
		users, err := decodeBasicAuthUsers(ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		u.UpdateUsers(users)
		synced = len(users)
		for _, item := range users {
			if item.Username != "" {
				keepUsers[item.Username] = struct{}{}
			}
		}
	case shadowTLSUserUpdater:
		users, err := decodeSlice[option.ShadowTLSUser](ctx, req.Users)
		if err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		if err = u.UpdateUsersE(users); err != nil {
			return usersSyncResponse{}, &syncError{status: http.StatusBadRequest, err: err}
		}
		synced = len(users)
		for _, item := range users {
			if item.Name != "" {
				keepUsers[item.Name] = struct{}{}
			}
		}
	default:
		return usersSyncResponse{}, &syncError{
			status: http.StatusNotImplemented,
			err:    E.New("hot user sync is not supported for type ", targetType, " (", req.Tag, ")"),
		}
	}

	kicked := 0
	if kickRemoved && s.tracker != nil {
		kicked = s.tracker.KickRemovedUsers(req.Tag, keepUsers)
	}
	return usersSyncResponse{
		Tag:    req.Tag,
		Type:   targetType,
		Synced: synced,
		Kicked: kicked,
	}, nil
}
