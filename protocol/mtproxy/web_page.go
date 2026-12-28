package mtproxy

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"html"
	"strconv"
	"strings"
)

const (
	webBridgeContextPrefix = "tdesktop-web-proxy-bridge-v1\n"
	webDefaultWSPath       = "/api/v1/socket"
	webMaxHostLen          = 253
	webCapabilityLen       = 43
	base64URLAlphabet      = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
)

var (
	errWebInvalidDomain = errors.New("mtproxy web: invalid domain")
	errWebInvalidWSPath = errors.New("mtproxy web: invalid ws_path")
	errWebInvalidToken  = errors.New("mtproxy web: invalid session token")
	errWebInvalidNonce  = errors.New("mtproxy web: invalid script nonce")
)

func normalizeWebProxyHost(input string) (string, error) {
	trimmed := strings.Trim(input, " \t\r\n")
	if len(trimmed) == 0 || len(trimmed) > webMaxHostLen {
		return "", errWebInvalidDomain
	}
	if trimmed[len(trimmed)-1] == '.' {
		return "", errWebInvalidDomain
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		switch c {
		case ':', '/', '?', '#', '@':
			return "", errWebInvalidDomain
		}
		if c >= 0x80 || c < 0x20 || c == 0x7f {
			return "", errWebInvalidDomain
		}
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b.WriteByte(c)
	}
	host := b.String()
	if !strings.ContainsRune(host, '.') {
		return "", errWebInvalidDomain
	}
	labels := strings.Split(host, ".")
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 {
			return "", errWebInvalidDomain
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return "", errWebInvalidDomain
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			alnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
			if !alnum && c != '-' {
				return "", errWebInvalidDomain
			}
		}
	}
	if lastLabelIsNumeric(host) {
		return "", errWebInvalidDomain
	}
	return host, nil
}

func lastLabelIsNumeric(host string) bool {
	label := host
	if dot := strings.LastIndexByte(host, '.'); dot >= 0 {
		label = host[dot+1:]
	}
	if len(label) == 0 {
		return false
	}
	isHex := len(label) >= 2 && label[0] == '0' && label[1] == 'x'
	digits := label
	if isHex {
		digits = label[2:]
	}
	for i := 0; i < len(digits); i++ {
		c := digits[i]
		decimal := c >= '0' && c <= '9'
		alpha := c >= 'a' && c <= 'f'
		if !decimal && !(isHex && alpha) {
			return false
		}
	}
	return true
}

func validateWebWSPath(wsPath string) error {
	if len(wsPath) == 0 || wsPath[0] != '/' || strings.HasPrefix(wsPath, "//") {
		return errWebInvalidWSPath
	}
	if strings.ContainsAny(wsPath, "?#\\") {
		return errWebInvalidWSPath
	}
	for i := 0; i < len(wsPath); i++ {
		if wsPath[i] < 0x20 || wsPath[i] == 0x7f {
			return errWebInvalidWSPath
		}
	}
	return nil
}

func deriveBridgeCapability(host string, secretBytes []byte) string {
	mac := hmac.New(sha256.New, secretBytes)
	mac.Write([]byte(webBridgeContextPrefix))
	mac.Write([]byte(host))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func isBase64URLString(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		ok := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_'
		if !ok {
			return false
		}
	}
	return true
}

func isCanonicalBase64URL43(value string) bool {
	if len(value) != webCapabilityLen || !isBase64URLString(value) {
		return false
	}
	last := strings.IndexByte(base64URLAlphabet, value[webCapabilityLen-1])
	return last >= 0 && last&3 == 0
}

func writeJSString(b *strings.Builder, value string) error {
	b.WriteByte('"')
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch c {
		case '"', '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case '<', '>', '&':
			b.WriteString(`\u00`)
			hex := strconv.FormatUint(uint64(c), 16)
			if len(hex) == 1 {
				b.WriteByte('0')
			}
			b.WriteString(hex)
		default:
			if c < 0x20 || c == 0x7f {
				return errWebInvalidWSPath
			}
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
	return nil
}

const bridgeDocumentHead = "<!doctype html>\n" +
	"<html lang=\"en\"><head>\n" +
	"<meta charset=\"utf-8\">\n" +
	"<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\n" +
	"<meta name=\"tproxy-token\" content=\""

const bridgePathMeta = "\">\n<meta name=\"tproxy-ws-path\" content=\""

const bridgeScriptOpen = "\">\n<title>Connection</title>\n</head><body>\n<script nonce=\""

const bridgeScriptVars = "\">\n(function(){\"use strict\";\nvar WS_PATH="

const bridgeTokenVar = ",TOKEN="

const bridgeScriptBody = ";\n" +
	"var QUEUE_BYTES=33554432,QUEUE_ITEMS=16384,MAX_FRAME=1048576,MAX_FRAMES=4096;\n" +
	"var client=null,nativeBridge=null,ws=null,wsReady=false,adopted=false,dead=false;\n" +
	"var replay=[],replayBytes=0,replayItems=0,sendIndex=0,attempts=0,retryTimer=0,pumpTimer=0;\n" +
	"var socketQueue=[],socketHead=0,socketItems=0,socketBytes=0;\n" +
	"var up=0,down=0,lastUp=0,lastDown=0;\n" +
	"var match=/^#android=([A-Za-z0-9_-]{43})$/.exec(location.hash||\"\"),androidNonce=match?match[1]:null;\n" +
	"function control(value){if(client&&!dead)try{client.control(value)}catch(e){}}\n" +
	"function status(value){control({t:\"status\",state:value})}\n" +
	"function clearReplay(){replay.length=0;replayBytes=0;replayItems=0;sendIndex=0}\n" +
	"function clearSocketQueue(){socketQueue.length=0;socketHead=0;socketItems=0;socketBytes=0}\n" +
	"function rawBuffered(){if(!ws||!wsReady)return 0;var value=Number(ws.bufferedAmount);return isFinite(value)&&value>0?value:0}\n" +
	"function compactSocketQueue(){if(socketHead===socketQueue.length){clearSocketQueue();return}if(socketHead>=1024&&socketHead*2>=socketQueue.length){socketQueue=socketQueue.slice(socketHead);socketHead=0}}\n" +
	"function reconcileSocketQueue(){var transmitted=socketBytes-rawBuffered();if(transmitted<=0)return;if(transmitted>socketBytes)transmitted=socketBytes;while(transmitted>0&&socketHead<socketQueue.length){var remaining=socketQueue[socketHead];if(transmitted<remaining){socketQueue[socketHead]=remaining-transmitted;socketBytes-=transmitted;transmitted=0;break}transmitted-=remaining;socketBytes-=remaining;socketItems--;socketHead++}compactSocketQueue()}\n" +
	"function recordSocketMessage(bytes){socketQueue.push(bytes);socketItems++;socketBytes+=bytes}\n" +
	"function finish(report){if(dead)return;if(report)status(\"failed\");dead=true;wsReady=false;if(retryTimer)try{clearTimeout(retryTimer)}catch(e){}if(pumpTimer)try{clearTimeout(pumpTimer)}catch(e){}retryTimer=0;pumpTimer=0;clearReplay();clearSocketQueue();var socket=ws;ws=null;if(socket)try{socket.close(1000)}catch(e){}if(nativeBridge)try{nativeBridge.onmessage=null}catch(e){}if(client)try{client.close()}catch(e){}client=null;nativeBridge=null}\n" +
	"function fail(){finish(true)}\n" +
	"function knownType(value){return value===1||value===2||value===3||value===4||value===5||value===6||value===16||value===17||value===18||value===19||value===31}\n" +
	"function splitFrames(value){var view=new DataView(value),result=[],offset=0;while(offset<value.byteLength){if(value.byteLength-offset<8||result.length>=MAX_FRAMES)throw new Error(\"invalid frame batch\");var type=view.getUint8(offset),size=view.getUint32(offset+4),end=offset+8+size;if(!knownType(type)||size>MAX_FRAME||end>value.byteLength)throw new Error(\"invalid frame\");result.push({type:type,id:(view.getUint8(offset+1)<<16)|(view.getUint8(offset+2)<<8)|view.getUint8(offset+3),size:size,data:value.slice(offset,end)});offset=end}if(!result.length)throw new Error(\"empty frame batch\");return result}\n" +
	"function deliver(value){var frames;try{frames=splitFrames(value)}catch(e){fail();return}reconcileSocketQueue();if(!adopted){if(frames.length!==1||frames[0].type!==17||frames[0].id!==0||frames[0].size!==0){fail();return}adopted=true;clearReplay()}down+=value.byteLength;try{if(client.native)for(var i=0;i<frames.length;i++)client.binary(frames[i].data);else client.binary(value)}catch(e){fail()}}\n" +
	"function schedulePump(){if(!pumpTimer)pumpTimer=setTimeout(function(){pumpTimer=0;pump()},10)}\n" +
	"function pump(){if(dead||adopted||!wsReady)return;while(sendIndex<replay.length){reconcileSocketQueue();if(replayItems+socketItems>=QUEUE_ITEMS){schedulePump();return}var value=replay[sendIndex],held=replayBytes+rawBuffered();if(value.byteLength>QUEUE_BYTES-held){schedulePump();return}try{ws.send(value)}catch(e){fail();return}recordSocketMessage(value.byteLength);up+=value.byteLength;sendIndex++}}\n" +
	"function send(value){if(dead||!(value instanceof ArrayBuffer)||!value.byteLength)return;reconcileSocketQueue();if(adopted){if(socketItems>=QUEUE_ITEMS||value.byteLength>QUEUE_BYTES-rawBuffered()){fail();return}try{ws.send(value);recordSocketMessage(value.byteLength);up+=value.byteLength}catch(e){fail()}return}if(replayItems+socketItems>=QUEUE_ITEMS||value.byteLength>QUEUE_BYTES-replayBytes-rawBuffered()){fail();return}replay.push(value);replayBytes+=value.byteLength;replayItems++;pump()}\n" +
	"function connect(){if(dead||ws)return;status(attempts?\"reconnecting\":\"connecting\");var socket;try{socket=new WebSocket(\"wss://\"+location.host+WS_PATH,\"tproxy-v1.\"+TOKEN)}catch(e){fail();return}ws=socket;socket.binaryType=\"arraybuffer\";socket.onopen=function(){if(ws!==socket||dead)return;wsReady=true;sendIndex=0;pump();status(\"connected\")};socket.onmessage=function(event){if(ws!==socket||dead)return;var value;try{value=event.data}catch(e){fail();return}if(!(value instanceof ArrayBuffer)||!value.byteLength){fail();return}deliver(value)};socket.onerror=function(){};socket.onclose=function(){if(ws!==socket)return;ws=null;wsReady=false;clearSocketQueue();if(dead)return;if(adopted||attempts>=2){fail();return}attempts++;retryTimer=setTimeout(function(){retryTimer=0;connect()},attempts*1000)}}\n" +
	"function clientControl(text){var value=null;try{value=JSON.parse(text)}catch(e){return}if(value&&value.t===\"close\")finish(false)}\n" +
	"function useNative(bridge){if(client||dead)return;nativeBridge=bridge;client={native:true,binary:function(value){bridge.postMessage(value)},control:function(value){bridge.postMessage(JSON.stringify(value))},close:function(){bridge.onmessage=null}};bridge.onmessage=function(event){try{var value=event.data;if(typeof value===\"string\"){clientControl(value);return}send(value)}catch(e){}};control({t:\"tproxy-android-init\",v:1,nonce:androidNonce});connect()}\n" +
	"function useParentPort(port){if(client||dead)return;client={native:false,binary:function(value){port.postMessage(value,[value])},control:function(value){port.postMessage(value)},close:function(){port.onmessage=null;if(port.close)port.close()}};port.onmessage=function(event){try{var value=event.data;if(value instanceof ArrayBuffer){send(value);return}if(value&&value.t===\"close\")finish(false)}catch(e){}};try{port.start()}catch(e){}connect()}\n" +
	"addEventListener(\"message\",function(event){try{if(client||dead||event.source!==parent||event.data===null||typeof event.data!==\"object\")return;var keys=Object.keys(event.data).sort();if(keys.length!==2||keys[0]!==\"t\"||keys[1]!==\"v\"||event.data.t!==\"tproxy-init\"||event.data.v!==1||!event.ports||event.ports.length!==1)return;var source=new URL(event.origin);if(source.protocol!==\"http:\"||source.hostname!==\"127.0.0.1\"||!source.port||source.origin!==event.origin)return;useParentPort(event.ports[0])}catch(e){}});\n" +
	"addEventListener(\"pagehide\",function(){finish(false)},{once:true});\n" +
	"setInterval(function(){if(!client||dead)return;var du=up-lastUp,dd=down-lastDown;if(!du&&!dd)return;lastUp=up;lastDown=down;control({t:\"traffic\",up:du,down:dd})},1000);\n" +
	"var native=null;try{native=window.TelegramWebProxy}catch(e){}\n" +
	"if(native&&typeof native.postMessage===\"function\"&&androidNonce)useNative(native);\n" +
	"try{history.replaceState(null,\"\",location.pathname)}catch(e){}\n" +
	"})();\n</script>\n</body></html>\n"

func renderSessionBridgeHTML(wsPath, token, nonce string) ([]byte, error) {
	if err := validateWebWSPath(wsPath); err != nil {
		return nil, err
	}
	if len(token) != webCapabilityLen || !isBase64URLString(token) {
		return nil, errWebInvalidToken
	}
	if len(nonce) == 0 || len(nonce) > 128 || !isBase64URLString(nonce) {
		return nil, errWebInvalidNonce
	}
	var b strings.Builder
	b.WriteString(bridgeDocumentHead)
	b.WriteString(token)
	b.WriteString(bridgePathMeta)
	b.WriteString(html.EscapeString(wsPath))
	b.WriteString(bridgeScriptOpen)
	b.WriteString(nonce)
	b.WriteString(bridgeScriptVars)
	if err := writeJSString(&b, wsPath); err != nil {
		return nil, err
	}
	b.WriteString(bridgeTokenVar)
	if err := writeJSString(&b, token); err != nil {
		return nil, err
	}
	b.WriteString(bridgeScriptBody)
	return []byte(b.String()), nil
}
