//go:build !android || xray_server

package main

import (
	"github.com/xtls/xray-core/main/commands/all"
	"github.com/xtls/xray-core/main/commands/base"
)

func registerExtraCommands() {
	base.RootCommand.Commands = append(base.RootCommand.Commands, all.Commands...)
}
