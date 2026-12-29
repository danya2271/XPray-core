//go:build xray_yaml

package serial

import (
	"bytes"
	"io"

	"github.com/ghodss/yaml"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/core/configpb"
	"github.com/xtls/xray-core/infra/conf"
	yamlv2 "gopkg.in/yaml.v2"
)

func init() { ReaderDecoderByFormat["yaml"] = DecodeYAMLConfig }

// DecodeYAMLConfig reads from reader and decode the config into *conf.Config
// using github.com/ghodss/yaml to convert yaml to json.
func DecodeYAMLConfig(reader io.Reader) (*conf.Config, error) {
	yamlFile, err := io.ReadAll(reader)
	if err != nil {
		return nil, errors.New("failed to read config file").Base(err)
	}

	jsonFile, err := yaml.YAMLToJSON(yamlFile)
	if err != nil {
		return nil, errors.New("failed to convert yaml to json").Base(err)
	}

	// YAMLToJSON stops at the first document. Check for more when a document
	// marker is possible, including in UTF-16 input.
	if bytes.Contains(yamlFile, []byte("---")) || bytes.IndexByte(yamlFile, 0) >= 0 {
		decoder := yamlv2.NewDecoder(bytes.NewReader(yamlFile))
		var doc any
		if err := decoder.Decode(&doc); err == nil && decoder.Decode(&doc) != io.EOF {
			return nil, errors.New("expected a single YAML document")
		}
	}

	return decodeJSON(jsonFile)
}

func LoadYAMLConfig(reader io.Reader) (*configpb.Config, error) {
	yamlConfig, err := DecodeYAMLConfig(reader)
	if err != nil {
		return nil, err
	}

	pbConfig, err := yamlConfig.Build()
	if err != nil {
		return nil, errors.New("failed to parse yaml config").Base(err)
	}

	return pbConfig, nil
}
