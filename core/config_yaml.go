//go:build xray_yaml

package core

import "github.com/xtls/xray-core/infra/conf/serial"

func init() {
	ConfigLoaders["yaml"] = &ConfigFormat{
		Name:      "YAML",
		Extension: []string{"yaml", "yml"},
		Loader:    textConfigLoader("yaml", serial.LoadYAMLConfig),
	}
}
