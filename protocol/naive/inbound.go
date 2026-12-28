package naive

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"os"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/listener"
	"github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing-box/common/uot"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/transport/v2rayhttp"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/auth"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	aTLS "github.com/sagernet/sing/common/tls"
	sHttp "github.com/sagernet/sing/protocol/http"
	"github.com/sagernet/sing/service/filemanager"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c" //nolint:staticcheck
)

var (
	ConfigureHTTP3ListenerFunc func(ctx context.Context, logger logger.Logger, listener *listener.Listener, handler http.Handler, tlsConfig tls.ServerConfig, options option.NaiveInboundOptions) (io.Closer, error)
	WrapError                  func(error) error
)

func RegisterInbound(registry *inbound.Registry) {
	inbound.Register[option.NaiveInboundOptions](registry, C.TypeNaive, NewInbound)
}

type Inbound struct {
	inbound.Adapter
	ctx               context.Context
	router            adapter.ConnectionRouterEx
	logger            logger.ContextLogger
	options           option.NaiveInboundOptions
	listener          *listener.Listener
	network           []string
	networkIsDefault  bool
	authenticator     *auth.Authenticator
	tlsConfig         tls.ServerConfig
	httpServer        *http.Server
	masqueradeHandler http.Handler
}

func NewInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.NaiveInboundOptions) (adapter.Inbound, error) {
	var connRouter adapter.ConnectionRouterEx = router
	if options.UDPOverTCP == nil || *options.UDPOverTCP {
		connRouter = uot.NewRouter(router, logger)
	}
	authenticator := auth.NewAuthenticator(options.Users)
	if authenticator == nil {
		authenticator = &auth.Authenticator{}
	}
	inbound := &Inbound{
		Adapter: inbound.NewAdapter(C.TypeNaive, tag),
		ctx:     ctx,
		router:  connRouter,
		logger:  logger,
		options: options,
		listener: listener.New(listener.Options{
			Context: ctx,
			Logger:  logger,
			Listen:  options.ListenOptions,
		}),
		networkIsDefault: options.Network == "",
		network:          options.Network.Build(),
		authenticator:    authenticator,
	}
	if common.Contains(inbound.network, N.NetworkUDP) {
		if options.TLS == nil || !options.TLS.Enabled {
			return nil, E.New("TLS is required for QUIC server")
		}
	}
	if options.TLS != nil && options.TLS.Enabled {
		tlsConfig, err := tls.NewServer(ctx, logger, common.PtrValueOrDefault(options.TLS))
		if err != nil {
			return nil, err
		}
		inbound.tlsConfig = tlsConfig
	}
	if common.Contains(inbound.network, N.NetworkTCP) && inbound.tlsConfig == nil {
		listenAddr := options.Listen.Build(netip.AddrFrom4([4]byte{127, 0, 0, 1}))
		if !listenAddr.IsLoopback() {
			logger.Warn("naive TCP running in plaintext h2c mode on non-loopback address ", listenAddr, "; ensure TLS is terminated upstream")
		}
	}
	if options.Masquerade != nil && options.Masquerade.Type != "" {
		handler, err := buildMasqueradeHandler(ctx, options.Masquerade)
		if err != nil {
			return nil, err
		}
		inbound.masqueradeHandler = handler
	}
	return inbound, nil
}

func buildMasqueradeHandler(ctx context.Context, masquerade *option.Hysteria2Masquerade) (http.Handler, error) {
	switch masquerade.Type {
	case C.Hysterai2MasqueradeTypeFile:
		masqueradeDirectory := filemanager.BasePath(ctx, os.ExpandEnv(masquerade.FileOptions.Directory))
		_, err := filemanager.ReadDir(ctx, masqueradeDirectory)
		if err != nil && !os.IsNotExist(err) {
			return nil, E.Cause(err, "read masquerade directory")
		}
		return http.FileServer(http.Dir(masqueradeDirectory)), nil
	case C.Hysterai2MasqueradeTypeProxy:
		masqueradeURL, err := url.Parse(masquerade.ProxyOptions.URL)
		if err != nil {
			return nil, E.Cause(err, "parse masquerade URL")
		}
		return &httputil.ReverseProxy{
			Rewrite: func(r *httputil.ProxyRequest) {
				r.SetURL(masqueradeURL)
				if !masquerade.ProxyOptions.RewriteHost {
					r.Out.Host = r.In.Host
				}
			},
			ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
				w.WriteHeader(http.StatusBadGateway)
			},
		}, nil
	case C.Hysterai2MasqueradeTypeString:
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			for key, values := range masquerade.StringOptions.Headers {
				for _, value := range values {
					w.Header().Add(key, value)
				}
			}
			if masquerade.StringOptions.StatusCode != 0 {
				w.WriteHeader(masquerade.StringOptions.StatusCode)
			}
			_, _ = w.Write([]byte(masquerade.StringOptions.Content))
		}), nil
	default:
		return nil, E.New("unknown masquerade type: ", masquerade.Type)
	}
}

func (n *Inbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	if n.tlsConfig != nil {
		err := n.tlsConfig.Start()
		if err != nil {
			return E.Cause(err, "create TLS config")
		}
		scope.Add(n.tlsConfig.Close)
	}
	scope.Add(n.listener.Close)
	if common.Contains(n.network, N.NetworkTCP) {
		tcpListener, err := n.listener.ListenTCP()
		if err != nil {
			return err
		}
		n.httpServer = &http.Server{
			//nolint:staticcheck
			Handler: h2c.NewHandler(n, &http2.Server{}),
			BaseContext: func(listener net.Listener) context.Context {
				return n.ctx
			},
		}
		listener := net.Listener(tcpListener)
		if n.tlsConfig != nil {
			if len(n.tlsConfig.NextProtos()) == 0 {
				n.tlsConfig.SetNextProtos([]string{http2.NextProtoTLS, "http/1.1"})
			} else if !common.Contains(n.tlsConfig.NextProtos(), http2.NextProtoTLS) {
				n.tlsConfig.SetNextProtos(append([]string{http2.NextProtoTLS}, n.tlsConfig.NextProtos()...))
			}
			listener = aTLS.NewListener(tcpListener, n.tlsConfig)
		}
		go func() {
			sErr := n.httpServer.Serve(listener)
			if sErr != nil && !errors.Is(sErr, http.ErrServerClosed) {
				n.logger.Error("http server serve error: ", sErr)
			}
		}()
		scope.Add(n.httpServer.Close)
	}

	if common.Contains(n.network, N.NetworkUDP) {
		http3Server, err := ConfigureHTTP3ListenerFunc(n.ctx, n.logger, n.listener, n, n.tlsConfig, n.options)
		if err == nil {
			scope.Add(http3Server.Close)
		} else if len(n.network) > 1 {
			n.logger.Warn(E.Cause(err, "naive http3 disabled"))
		} else {
			return err
		}
	}

	return nil
}

func (n *Inbound) UpdateUsers(users []auth.User) {
	n.authenticator.UpdateUsers(users)
}

func (n *Inbound) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	ctx := log.ContextWithNewID(request.Context())
	if request.Method != "CONNECT" {
		n.rejectRequest(writer, request)
		n.badRequest(ctx, request, E.New("not CONNECT request"))
		return
	} else if request.Header.Get("Padding") == "" {
		n.rejectRequest(writer, request)
		n.badRequest(ctx, request, E.New("missing naive padding"))
		return
	}
	userName, password, authOk := sHttp.ParseBasicAuth(request.Header.Get("Proxy-Authorization"))
	if authOk {
		authOk = n.authenticator.Verify(userName, password)
	}
	if !authOk {
		n.rejectRequest(writer, request)
		n.badRequest(ctx, request, E.New("authorization failed"))
		return
	}
	writer.Header().Set("Padding", generatePaddingHeader())
	writer.WriteHeader(http.StatusOK)
	flusher, _ := writer.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}

	hostPort := request.Header.Get("-connect-authority")
	if hostPort == "" {
		hostPort = request.URL.Host
		if hostPort == "" {
			hostPort = request.Host
		}
	}
	var source M.Socksaddr
	if len(n.options.TrustedProxies) > 0 {
		source = listener.TrustedHTTPClientAddr(request, n.options.TrustedProxies)
	} else {
		source = sHttp.SourceAddress(request)
	}
	destination := M.ParseSocksaddr(hostPort).Unwrap()

	if hijacker, isHijacker := writer.(http.Hijacker); isHijacker {
		conn, reader, err := hijacker.Hijack()
		if err != nil {
			n.badRequest(ctx, request, E.New("hijack failed"))
			return
		}
		if cacheLen := reader.Reader.Buffered(); cacheLen > 0 {
			cache := buf.NewSize(cacheLen)
			_, err = cache.ReadFullFrom(reader.Reader, cacheLen)
			if err != nil {
				cache.Release()
				conn.Close()
				n.badRequest(ctx, request, E.Cause(err, "read cache"))
				return
			}
			conn = bufio.NewCachedConn(conn, cache)
		}
		n.newConnection(ctx, false, &naiveConn{Conn: conn}, userName, source, destination)
	} else {
		n.newConnection(ctx, true, &naiveH2Conn{
			reader:        request.Body,
			writer:        writer,
			flusher:       flusher,
			remoteAddress: source,
		}, userName, source, destination)
	}
}

func (n *Inbound) newConnection(ctx context.Context, waitForClose bool, conn net.Conn, userName string, source M.Socksaddr, destination M.Socksaddr) {
	if userName != "" {
		n.logger.InfoContext(ctx, "[", userName, "] inbound connection from ", source)
		n.logger.InfoContext(ctx, "[", userName, "] inbound connection to ", destination)
	} else {
		n.logger.InfoContext(ctx, "inbound connection from ", source)
		n.logger.InfoContext(ctx, "inbound connection to ", destination)
	}
	var metadata adapter.InboundContext
	metadata.Inbound = n.Tag()
	metadata.InboundType = n.Type()
	//nolint:staticcheck
	metadata.InboundDetour = n.listener.ListenOptions().Detour
	//nolint:staticcheck
	metadata.Source = source
	metadata.Destination = destination
	metadata.OriginDestination = M.SocksaddrFromNet(conn.LocalAddr()).Unwrap()
	metadata.User = userName
	if !waitForClose {
		n.router.RouteConnectionEx(ctx, conn, metadata, nil)
	} else {
		done := make(chan struct{})
		wrapper := v2rayhttp.NewHTTP2Wrapper(conn)
		n.router.RouteConnectionEx(ctx, wrapper, metadata, N.OnceClose(func(it error) {
			close(done)
		}))
		<-done
		wrapper.CloseWrapper()
	}
}

func (n *Inbound) badRequest(ctx context.Context, request *http.Request, err error) {
	n.logger.ErrorContext(ctx, E.Cause(err, "process connection from ", request.RemoteAddr))
}

func (n *Inbound) rejectRequest(writer http.ResponseWriter, request *http.Request) {
	if n.masqueradeHandler != nil {
		if request.Method == http.MethodConnect {
			cloned := request.Clone(request.Context())
			cloned.Method = http.MethodGet
			cloned.URL = &url.URL{Path: "/"}
			cloned.RequestURI = "/"
			cloned.Body = http.NoBody
			cloned.ContentLength = 0
			cloned.Header.Del("Proxy-Authorization")
			cloned.Header.Del("Padding")
			cloned.Header.Del("-connect-authority")
			n.masqueradeHandler.ServeHTTP(writer, cloned)
		} else {
			n.masqueradeHandler.ServeHTTP(writer, request)
		}
		return
	}
	http.NotFound(writer, request)
}
