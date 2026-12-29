//go:build xray_slim && !xray_server && !xray_api

package core

import "google.golang.org/protobuf/proto"

// A slim client must reject management configurations, not silently ignore them.
type commandConfig struct{}

func (commandConfig) decode(proto.Message) bool { return false }
func (commandConfig) install(*Instance) error   { return nil }
