//go:build !xray_server

package conf

import "github.com/xtls/xray-core/core/configpb"

func (c *Config) buildDistroApps(_ *configpb.Config) error {
	return c.rejectDisabledConfigs()
}
