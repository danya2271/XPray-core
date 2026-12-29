//go:build !xray_slim || xray_server || xray_api

package core

import (
	"context"

	"github.com/xtls/xray-core/app/commander"
	logcommand "github.com/xtls/xray-core/app/log/command"
	observatorycommand "github.com/xtls/xray-core/app/observatory/command"
	proxymancommand "github.com/xtls/xray-core/app/proxyman/command"
	routercommand "github.com/xtls/xray-core/app/router/command"
	statscommand "github.com/xtls/xray-core/app/stats/command"
	"github.com/xtls/xray-core/common/serial"
	"google.golang.org/protobuf/proto"
)

type CommandServiceCreator = Creator[func(context.Context, proto.Message) (commander.Service, error)]

// CommandServices maps protobuf message names to gRPC service creators. Update it before creating instances.
var CommandServices = map[string]CommandServiceCreator{
	serial.GetMessageType((*commander.ReflectionConfig)(nil)): commandCreator(commander.NewReflectionService),
	serial.GetMessageType((*logcommand.Config)(nil)):          commandCreator(logcommand.NewService),
	serial.GetMessageType((*observatorycommand.Config)(nil)):  commandCreator(observatorycommand.NewService),
	serial.GetMessageType((*proxymancommand.Config)(nil)):     commandCreator(proxymancommand.NewService),
	serial.GetMessageType((*routercommand.Config)(nil)):       commandCreator(routercommand.NewService),
	serial.GetMessageType((*statscommand.Config)(nil)):        commandCreator(statscommand.NewService),
}

func commandCreator[T commander.Service, C any, P interface {
	*C
	proto.Message
}](build func(context.Context, P) (T, error)) CommandServiceCreator {
	return CommandServiceCreator{
		NewConfig: func() proto.Message { return P(new(C)) },
		Build: func(ctx context.Context, config proto.Message) (commander.Service, error) {
			return build(ctx, config.(P))
		},
	}
}

type commandConfig struct {
	config *commander.Config
}

func (c *commandConfig) decode(message proto.Message) bool {
	var ok bool
	c.config, ok = message.(*commander.Config)
	return ok
}

func (c commandConfig) install(s *Instance) error {
	if c.config == nil {
		return nil
	}
	ctx := s.Ctx
	services := make([]commander.Service, 0, len(c.config.Service))
	for _, message := range c.config.Service {
		build, config, err := decodeConfig(message, CommandServices, "command service")
		if err != nil {
			return err
		}
		service, err := build(ctx, config)
		if err != nil {
			return err
		}
		services = append(services, service)
	}
	s.AddComponents(commander.New(ctx, c.config, services))
	return nil
}
