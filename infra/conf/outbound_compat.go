package conf

import (
	"encoding/json"
	"strings"

	"github.com/xtls/xray-core/common/errors"
)

// Translate a saved outbound before invoking the normal protocol loader. In
// particular, transport security checks must see the actual address. Never
// silently select an endpoint/user or overwrite a conflicting flat field.
func (c *OutboundDetourConfig) outboundSettings(data []byte) ([]byte, error) {
	var key string
	protocol := strings.ToLower(c.Protocol)
	switch protocol {
	case "vless", "vmess":
		key = "vnext"
	case "socks", "http", "trojan", "shadowsocks":
		key = "servers"
	default:
		return data, nil
	}
	type object = map[string]json.RawMessage
	var settings object
	if err := json.Unmarshal(data, &settings); err != nil {
		return nil, err
	}
	if settings == nil {
		return nil, errors.New("expected outbound settings object")
	}
	raw, nested := settings[key]
	if !nested && c.LegacyMux == nil {
		return data, nil
	}
	if nested {
		var servers []object
		if err := json.Unmarshal(raw, &servers); err != nil || len(servers) != 1 || servers[0] == nil {
			return nil, errors.New("expected exactly one outbound server in ", key)
		}
		delete(settings, key)
		server := servers[0]
		if server["address"] == nil || server["port"] == nil || string(server["address"]) == "null" || string(server["port"]) == "null" {
			return nil, errors.New("missing legacy outbound address or port")
		}
		// encoding/json matches struct fields without regard to case.
		seen := map[string]bool{key: true, "users": true}
		for k := range settings {
			seen[strings.ToLower(k)] = true
		}
		merge := func(fields object) error {
			for k, v := range fields {
				if _, exists := seen[strings.ToLower(k)]; exists {
					return errors.New("conflicting legacy outbound field: ", k)
				}
				seen[strings.ToLower(k)] = true
				settings[k] = v
			}
			return nil
		}
		if key == "vnext" || server["users"] != nil {
			var users []object
			if err := json.Unmarshal(server["users"], &users); err != nil || len(users) > 1 || (key == "vnext" && len(users) != 1) {
				return nil, errors.New("expected a single outbound user")
			}
			delete(server, "users")
			if len(users) == 1 {
				if users[0] == nil {
					return nil, errors.New("invalid legacy outbound user")
				}
				if err := merge(users[0]); err != nil {
					return nil, err
				}
			}
		}
		if err := merge(server); err != nil {
			return nil, err
		}
	}
	if c.LegacyMux != nil && settings["multiplex"] == nil && (key == "vnext" || protocol == "socks") {
		var old struct {
			Enabled bool   `json:"enabled"`
			TCP     int16  `json:"concurrency"`
			UDP     int16  `json:"xudpConcurrency"`
			Policy  string `json:"xudpProxyUDP443"`
		}
		if json.Unmarshal(c.LegacyMux, &old) == nil && old.Enabled {
			if old.TCP == 0 {
				old.TCP = 8
			}
			mux := MultiplexConfig{MaxInnerConns: max(0, old.TCP), XudpMaxInnerConns: max(0, old.UDP), XudpProxyUDP443: old.Policy}
			// The SOCKS extension carries datagrams only; ordinary TCP stays independent.
			if protocol == "socks" {
				mux.MaxInnerConns = 0
			}
			encoded, err := json.Marshal(mux)
			if err != nil {
				return nil, err
			}
			settings["multiplex"] = encoded
		}
	}
	return json.Marshal(settings)
}

// Do not mutate shared stream or socket settings when rebuilding a profile.
func (c *OutboundDetourConfig) outboundStream() (*StreamConfig, error) {
	if c.ProxySettings == nil {
		return c.StreamSetting, nil
	}
	var legacy struct {
		Tag string `json:"tag"`
	}
	if err := json.Unmarshal(*c.ProxySettings, &legacy); err != nil || strings.TrimSpace(legacy.Tag) == "" || legacy.Tag == c.Tag {
		return nil, errors.New("invalid outbound proxySettings.tag")
	}
	var stream StreamConfig
	if c.StreamSetting != nil {
		stream = *c.StreamSetting
	}
	var socket SocketConfig
	if stream.SocketSettings != nil {
		socket = *stream.SocketSettings
	}
	if socket.DialerProxy != "" && socket.DialerProxy != legacy.Tag {
		return nil, errors.New("conflicting proxySettings and dialerProxy")
	}
	socket.DialerProxy = legacy.Tag
	stream.SocketSettings = &socket
	return &stream, nil
}
