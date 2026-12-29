package conf_test

import (
	"encoding/json"
	"testing"

	"github.com/xtls/xray-core/infra/conf"
	"google.golang.org/protobuf/proto"
)

func TestSavedOutboundMatchesFlatProfile(t *testing.T) {
	const user = `"id":"d19768cb-2891-4c3c-b45d-863f8fd64b6d","encryption":"none"`
	const endpoint = `"address":"127.0.0.1","port":443`
	const auth = `"user":"u","pass":"p"`
	for _, tc := range []struct{ protocol, nested, flat string }{
		{"vless", `"vnext":[{` + endpoint + `,"users":[{` + user + `}]}]`, endpoint + `,` + user},
		{"socks", `"servers":[{` + endpoint + `,"users":[{` + auth + `}]}]`, endpoint + `,` + auth},
		{"http", `"servers":[{` + endpoint + `,"users":[{` + auth + `}]}]`, endpoint + `,` + auth},
		{"trojan", `"servers":[{` + endpoint + `,"password":"p"}]`, endpoint + `,"password":"p"`},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			build := func(fields, stream string) proto.Message {
				input := `{"protocol":"` + tc.protocol + `","settings":{` + fields + `},` + stream + `}`
				var config conf.OutboundDetourConfig
				if err := json.Unmarshal([]byte(input), &config); err != nil {
					t.Fatal(err)
				}
				before, _ := json.Marshal(config)
				result, err := config.Build()
				if err != nil {
					t.Fatal(err)
				}
				after, _ := json.Marshal(config)
				if string(before) != string(after) {
					t.Error("mutated original profile")
				}
				return result
			}
			saved := build(tc.nested, `"proxySettings":{"tag":"entry"},"streamSettings":{"sockopt":{"mark":42}}`)
			flat := build(tc.flat, `"streamSettings":{"sockopt":{"dialerProxy":"entry","mark":42}}`)
			if !proto.Equal(saved, flat) {
				t.Fatal("legacy profile differs from flat profile")
			}
		})
	}
}

func TestRejectAmbiguousOrInsecureSavedProfile(t *testing.T) {
	for name, input := range map[string]string{
		"several servers": `{"protocol":"socks","settings":{"servers":[{},{}]}}`,
		"several users":   `{"protocol":"socks","settings":{"servers":[{"address":"localhost","port":1080,"users":[{},{}]}]}}`,
		"mixed address":   `{"protocol":"socks","settings":{"Address":"localhost","servers":[{"address":"example.com","port":1080}]}}`,
		"mixed proxies":   `{"protocol":"freedom","proxySettings":{"tag":"a"},"streamSettings":{"sockopt":{"dialerProxy":"b"}}}`,
		"self proxy":      `{"protocol":"freedom","tag":"a","proxySettings":{"tag":"a"}}`,
		"no encryption":   `{"protocol":"trojan","settings":{"servers":[{"address":"1.1.1.1","port":443,"password":"p"}]}}`,
		"insecure TLS":    `{"protocol":"trojan","settings":{"servers":[{"address":"1.1.1.1","port":443,"password":"p"}]},"streamSettings":{"security":"tls","tlsSettings":{"allowInsecure":true}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			var c conf.OutboundDetourConfig
			if err := json.Unmarshal([]byte(input), &c); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Build(); err == nil {
				t.Fatal("accepted invalid profile")
			}
		})
	}
}

func TestSocksXUDPRequiresCredentials(t *testing.T) {
	for _, input := range []string{`{"xudp":true}`, `{"xudp":true,"auth":"password"}`, `{"xudp":true,"auth":"password","accounts":[{"user":"u"}]}`} {
		var c conf.SocksServerConfig
		if err := json.Unmarshal([]byte(input), &c); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Build(); err == nil {
			t.Fatal("accepted XUDP without password authentication")
		}
	}
}
