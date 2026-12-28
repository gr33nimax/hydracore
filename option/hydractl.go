package option

type HydraCtlServiceOptions struct {
	ListenUnix string `json:"listen_unix,omitempty"`
	SocketMode string `json:"socket_mode,omitempty"`
}
