package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"syscall"

	"github.com/xtls/xray-core/common/cmdarg"
	"github.com/xtls/xray-core/common/errors"
	clog "github.com/xtls/xray-core/common/log"
	"github.com/xtls/xray-core/common/platform"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/main/commands/base"
	"github.com/xtls/xray-core/transport/internet/handoff"
)

var cmdRun = &base.Command{
	UsageLine: "{{.Exec}} run [-c config.json] [-confdir dir]",
	Short:     "Run Xray with config, the default command",
	Long: `
Run Xray with config, the default command.

The -config=file, -c=file flags set the config files for
Xray. Multiple assign is accepted.

The -confdir=dir flag sets a dir with multiple json config

The -format=json flag sets the format of config files.
Default "auto".

The -test flag tells Xray to test config files only,
without launching the server.

The -dump flag tells Xray to print the merged config.
	`,
}

// The --lua-privileged-pubkey=key flag sets the trusted Ed25519 public key
// for privileged local Lua scripts, encoded as unpadded Base64URL.

func init() {
	cmdRun.Run = executeRun // break init loop
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
}

var (
	configFiles cmdarg.Arg // "Config file for Xray.", the option is customed type, parse in main
	configDir   string
	dump        = cmdRun.Flag.Bool("dump", false, "Dump merged config only, without launching Xray server.")
	test        = cmdRun.Flag.Bool("test", false, "Test config file only, without launching Xray server.")
	format      = cmdRun.Flag.String("format", "auto", "Format of input file.")
	handoffFile = cmdRun.Flag.String("handoff-manifest", "", "Start a paused generation using inherited listeners and a private local control socket.")
	// TODO: Restore this flag and its help text when Lua privileged signature authorization is re-enabled.
	// luaPrivilegedPublicKey = cmdRun.Flag.String("lua-privileged-pubkey", "", "Unpadded Base64URL Ed25519 public key for privileged local Lua scripts.")

	/* We have to do this here because Golang's Test will also need to parse flag, before
	 * main func in this file is run.
	 */
	_ = func() bool {
		cmdRun.Flag.Var(&configFiles, "config", "Config path for Xray.")
		cmdRun.Flag.Var(&configFiles, "c", "Short alias of -config")
		cmdRun.Flag.StringVar(&configDir, "confdir", "", "A dir with multiple json config")

		return true
	}()
)

func executeRun(cmd *base.Command, args []string) {
	if len(args) > 0 {
		base.Errorf("unexpected argument %q (use -c for each config file)", args[0])
		cmd.Usage()
	}
	if *dump {
		clog.ReplaceWithSeverityLogger(clog.Severity_Warning)
		config, err := core.GetMergedConfigWithFormat(getConfigFormat(), getConfigFilePath(false))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(23)
		}
		_, err = fmt.Print(config)
		base.CheckWrite(err)
		return
	}

	ctx := context.Background()
	var generation *handoff.Generation
	var controlPath string
	if *handoffFile != "" && !*test {
		manifest, err := loadHandoffManifest(*handoffFile)
		if err != nil {
			log.Fatalf("Failed to read handoff manifest: %v", err)
		}
		if err := handoff.AwaitStartup(manifest); err != nil {
			log.Fatalf("Handoff launch was not committed: %v", err)
		}
		generation, err = handoff.ImportGeneration(manifest)
		if err != nil {
			log.Fatalf("Failed to start handoff generation: %v", err)
		}
		defer generation.Close()
		ctx = handoff.WithGeneration(ctx, generation)
		controlPath = manifest.Control
	}

	printVersion()
	server, err := startXrayWithContext(ctx)
	if err != nil {
		fmt.Println("Failed to start:", err)
		// Configuration error. Exit with a special value to prevent systemd from restarting.
		os.Exit(23)
	}

	if *test {
		fmt.Println("Configuration OK.")
		os.Exit(0)
	}

	if err := server.Start(); err != nil {
		fmt.Println("Failed to start:", err)
		os.Exit(-1)
	}
	defer server.Close()

	// Explicitly triggering GC to remove garbage from config loading.
	runtime.GC()
	debug.FreeOSMemory()
	if generation != nil {
		if err := generation.Ready(); err != nil {
			log.Fatalf("Handoff generation not ready: %v", err)
		}
		listener, err := handoff.ListenControl(controlPath, generation)
		if err != nil {
			log.Fatalf("Failed to publish handoff control socket: %v", err)
		}
		defer listener.Close()
	}

	{
		osSignals := make(chan os.Signal, 1)
		signal.Notify(osSignals, os.Interrupt, syscall.SIGTERM)
		<-osSignals
	}
}

func loadHandoffManifest(path string) (handoff.Manifest, error) {
	f, err := os.Open(path)
	if err != nil {
		return handoff.Manifest{}, err
	}
	defer f.Close()
	return handoff.ReadManifest(f)
}

func fileExists(file string) bool {
	info, err := os.Stat(file)
	return err == nil && !info.IsDir()
}

func dirExists(file string) bool {
	if file == "" {
		return false
	}
	info, err := os.Stat(file)
	return err == nil && info.IsDir()
}

func readConfDir(dirPath string) {
	confs, err := os.ReadDir(dirPath)
	if err != nil {
		log.Fatalln(err)
	}
	format := getConfigFormat()
	for _, f := range confs {
		if f.IsDir() {
			continue
		}
		fileFormat := core.GetFormat(f.Name())
		if fileFormat != "" && fileFormat != "protobuf" && (format == "auto" || format == fileFormat) {
			configFiles.Set(path.Join(dirPath, f.Name()))
		}
	}
}

func getConfigFilePath(verbose bool) cmdarg.Arg {
	if dirExists(configDir) {
		if verbose {
			log.Println("Using confdir from arg:", configDir)
		}
		before := len(configFiles)
		readConfDir(configDir)
		if len(configFiles) == before {
			log.Printf("No matching config files in -confdir %q", configDir)
		}
	} else {
		if configDir != "" {
			log.Printf("Ignoring invalid -confdir %q", configDir)
		}
		if envConfDir := platform.GetConfDirPath(); dirExists(envConfDir) {
			if verbose {
				log.Println("Using confdir from env:", envConfDir)
			}
			readConfDir(envConfDir)
		}
	}

	if len(configFiles) > 0 {
		return configFiles
	}

	if workingDir, err := os.Getwd(); err == nil {
		suffixes := []string{".json", ".jsonc"}
		for _, format := range []string{"toml", "yaml"} {
			if loader := core.ConfigLoaders[format]; loader != nil {
				for _, ext := range loader.Extension {
					suffixes = append(suffixes, "."+ext)
				}
			}
		}
		for _, suffix := range suffixes {
			configFile := filepath.Join(workingDir, "config"+suffix)
			if fileExists(configFile) {
				if verbose {
					log.Println("Using default config: ", configFile)
				}
				return cmdarg.Arg{configFile}
			}
		}
	}

	if configFile := platform.GetConfigurationPath(); fileExists(configFile) {
		if verbose {
			log.Println("Using config from env: ", configFile)
		}
		return cmdarg.Arg{configFile}
	}

	if verbose {
		log.Println("Using config from STDIN")
	}
	return cmdarg.Arg{"stdin:"}
}

func getConfigFormat() string {
	f := core.GetFormatByExtension(*format)
	if f == "" {
		f = "auto"
	}
	return f
}

func startXrayWithContext(ctx context.Context) (core.Server, error) {
	// TODO: Restore public key initialization when Lua privileged signature authorization is re-enabled.
	// if err := lua.SetPrivilegedPublicKey(*luaPrivilegedPublicKey); err != nil {
	// 	return nil, errors.New("failed to configure Lua privileged authorization").Base(err)
	// }

	configFiles := getConfigFilePath(true)

	c, err := core.LoadConfig(getConfigFormat(), configFiles)
	if err != nil {
		return nil, errors.New("failed to load config files: [", configFiles.String(), "]").Base(err)
	}

	server, err := core.NewWithContext(ctx, c)
	if err != nil {
		return nil, errors.New("failed to create server").Base(err)
	}

	return server, nil
}
