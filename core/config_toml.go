//go:build xray_toml

package core

import "github.com/xtls/xray-core/infra/conf/serial"

func init() {
	ConfigLoaders["toml"] = &ConfigFormat{
		Name:      "TOML",
		Extension: []string{"toml"},
		Loader:    textConfigLoader("toml", serial.LoadTOMLConfig),
	}
}
