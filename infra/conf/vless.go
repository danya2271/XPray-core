package conf

import (
	"encoding/base64"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/serial"
	"github.com/xtls/xray-core/common/uuid"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vless/outbound"
	"google.golang.org/protobuf/proto"
)

type VLessReverseConfig struct {
	Tag      string          `json:"tag"`
	Sniffing *SniffingConfig `json:"sniffing"`
}

func (c *VLessReverseConfig) Build() (*vless.Reverse, error) {
	if c.Tag == "" {
		return nil, errors.New(`VLESS reverse: "tag" can't be empty`)
	}
	r := &vless.Reverse{
		Tag: c.Tag,
	}
	if c.Sniffing != nil {
		sc, err := c.Sniffing.Build()
		if err != nil {
			return nil, errors.New(`VLESS reverse: invalid "sniffing" config`).Base(err)
		}
		r.Sniffing = sc
	}
	return r, nil
}

type MultiplexConfig struct {
	MaxInnerConns     int16  `json:"maxInnerConns"`
	XudpMaxInnerConns int16  `json:"xudpMaxInnerConns"`
	XudpProxyUDP443   string `json:"xudpProxyUDP443"`
	MaxReuseTimes     int32  `json:"maxReuseTimes"`
	XudpMaxReuseTimes int32  `json:"xudpMaxReuseTimes"`
}

func (c *MultiplexConfig) Build() (*vless.Multiplex, error) {
	if c == nil {
		return nil, nil
	}
	udp443 := c.XudpProxyUDP443
	if udp443 == "" {
		udp443 = "reject"
	}
	return (&vless.Multiplex{
		MaxInnerConns:     int32(c.MaxInnerConns),
		XudpMaxInnerConns: int32(c.XudpMaxInnerConns),
		XudpProxyUDP443:   udp443,
		MaxReuseTimes:     c.MaxReuseTimes,
		XudpMaxReuseTimes: c.XudpMaxReuseTimes,
	}).NormalizeConfig()
}

type VLessOutboundConfig struct {
	Address    Address             `json:"address"`
	Port       uint16              `json:"port"`
	Level      uint32              `json:"level"`
	Email      string              `json:"email"`
	Id         string              `json:"id"`
	Flow       string              `json:"flow"`
	Seed       string              `json:"seed"`
	Encryption string              `json:"encryption"`
	Multiplex  *MultiplexConfig    `json:"multiplex"`
	Reverse    *VLessReverseConfig `json:"reverse"`
	Testpre    uint32              `json:"testpre"`
	Testseed   []uint32            `json:"testseed"`

	LegacyVnext json.RawMessage `json:"vnext"` // removed legacy nested format
}

// Build implements Buildable
func (c *VLessOutboundConfig) Build() (proto.Message, error) {
	if c.LegacyVnext != nil {
		return nil, errors.PrintRemovedFeatureError(`VLESS outbound "settings.vnext"`, `flat "settings" ("address", "port", ... directly in "settings")`)
	}
	multiplex, err := c.Multiplex.Build()
	if err != nil {
		return nil, err
	}
	config := &outbound.Config{Multiplex: multiplex}

	uid, err := uuid.ParseString(c.Id)
	if err != nil {
		return nil, err
	}

	switch c.Flow {
	case "":
	case vless.XRV, vless.XRV + "-udp443":
	default:
		return nil, errors.New(`VLESS users: "flow" doesn't support "` + c.Flow + `" in this version`)
	}

	spec := &protocol.ServerEndpoint{
		Address: c.Address.Build(),
		Port:    uint32(c.Port),
	}
	user := &protocol.User{
		Level: c.Level,
		Email: c.Email,
	}
	account := &vless.Account{
		Id:   uid.String(),
		Flow: c.Flow,
		// Seed: c.Seed,
		Encryption: c.Encryption,
		Testpre:    c.Testpre,
		Testseed:   c.Testseed,
	}
	if c.Reverse != nil {
		rvs, err := c.Reverse.Build()
		if err != nil {
			return nil, err
		}
		account.Reverse = rvs
	}

	enc, err := parseVLESSEncryption(account.Encryption, true)
	if err != nil {
		return nil, err
	}
	account.Encryption = enc.key
	account.Padding = enc.padding
	account.XorMode = enc.xorMode
	account.Seconds = enc.seconds

	user.Account = serial.ToTypedMessage(account)
	spec.User = user

	config.Vnext = spec
	return config, nil
}

type parsedVLESSEncryption struct {
	key         string
	padding     string
	xorMode     uint32
	seconds     uint32
	secondsFrom int64
	secondsTo   int64
}

func parseVLESSEncryption(raw string, isOutbound bool) (parsedVLESSEncryption, error) {
	field, scope := "decryption", "settings"
	if isOutbound {
		field, scope = "encryption", "users"
	}
	if raw == "" {
		return parsedVLESSEncryption{}, errors.New(`VLESS `, scope, `: please add/set "`, field, `":"none"`)
	}
	if raw == "none" {
		return parsedVLESSEncryption{key: "none"}, nil
	}
	s := strings.Split(raw, ".")
	if len(s) < 4 || s[0] != "mlkem768x25519plus" {
		return parsedVLESSEncryption{}, errors.New(`VLESS `, scope, `: unsupported "`, field, `": `, raw)
	}
	var out parsedVLESSEncryption
	switch s[1] {
	case "native":
	case "xorpub":
		out.xorMode = 1
	case "random":
		out.xorMode = 2
	default:
		return parsedVLESSEncryption{}, errors.New(`VLESS `, scope, `: unsupported "`, field, `" mode: `, s[1])
	}
	if isOutbound {
		switch s[2] {
		case "1rtt":
		case "0rtt":
			out.seconds = 1
		default:
			return parsedVLESSEncryption{}, errors.New(`VLESS `, scope, `: unsupported "`, field, `" rtt: `, s[2])
		}
	} else {
		t := strings.SplitN(strings.TrimSuffix(s[2], "s"), "-", 2)
		i, err := strconv.Atoi(t[0])
		if err != nil {
			return parsedVLESSEncryption{}, errors.New(`VLESS `, scope, `: invalid "`, field, `" seconds: `, s[2]).Base(err)
		}
		out.secondsFrom = int64(i)
		if len(t) == 2 {
			i, err := strconv.Atoi(t[1])
			if err != nil {
				return parsedVLESSEncryption{}, errors.New(`VLESS `, scope, `: invalid "`, field, `" seconds: `, s[2]).Base(err)
			}
			out.secondsTo = int64(i)
		}
	}
	altKeyLen := 64
	if isOutbound {
		altKeyLen = 1184
	}
	padding := 0
	for i, r := range s[3:] {
		if len(r) < 20 {
			padding += len(r) + 1
			continue
		}
		for _, r := range s[3+i:] {
			b, err := base64.RawURLEncoding.DecodeString(r)
			if err != nil || (len(b) != 32 && len(b) != altKeyLen) {
				return parsedVLESSEncryption{}, errors.New(`VLESS `, scope, `: invalid "`, field, `" key segment`)
			}
		}
		rest := raw[27+len(s[2]):]
		if padding > 0 {
			out.padding = rest[:padding-1]
			rest = rest[padding:]
		}
		out.key = rest
		return out, nil
	}
	return parsedVLESSEncryption{}, errors.New(`VLESS `, scope, `: missing "`, field, `" key segment`)
}
