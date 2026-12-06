package hydracore

import "sync"

var (
	vkTeamsStoreMu   sync.RWMutex
	vkTeamsStorePath string
)

// SetVKTeamsStorePath points the VK Teams guest credential cache at a persistent file
// in the runtime working directory so reconnects can reuse 8-hour guest TURN credentials
// without registering a fresh VK Teams guest each time.
func SetVKTeamsStorePath(path string) {
	vkTeamsStoreMu.Lock()
	vkTeamsStorePath = path
	vkTeamsStoreMu.Unlock()
}

func VKTeamsStorePath() string {
	vkTeamsStoreMu.RLock()
	path := vkTeamsStorePath
	vkTeamsStoreMu.RUnlock()
	return path
}
