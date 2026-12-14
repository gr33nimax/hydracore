package libbox

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type testBasePlatformInterface struct {
	PlatformInterface
}

type testAppStorePlatformInterface struct {
	PlatformInterface
	underAppStore bool
}

func (t testAppStorePlatformInterface) UnderAppStore() bool {
	return t.underAppStore
}

func TestPlatformInterfaceWrapperUnderAppStore(t *testing.T) {
	t.Parallel()

	require.False(t, (*platformInterfaceStub)(nil).UnderAppStore())
	require.False(t, (&platformInterfaceWrapper{iif: testBasePlatformInterface{}}).UnderAppStore())
	require.True(t, (&platformInterfaceWrapper{iif: testAppStorePlatformInterface{underAppStore: true}}).UnderAppStore())
	require.False(t, (&platformInterfaceWrapper{iif: testAppStorePlatformInterface{underAppStore: false}}).UnderAppStore())
}
