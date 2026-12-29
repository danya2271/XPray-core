package serial

import (
	"encoding/json"
	"io"

	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/core/configpb"
	"github.com/xtls/xray-core/infra/conf"
	json_reader "github.com/xtls/xray-core/infra/conf/json"
)

// DecodeJSONConfig accepts JSON with Java/Python-style comments via json_reader.Reader.
func DecodeJSONConfig(reader io.Reader) (*conf.Config, error) {
	return DecodeJSONConfigStrict(&json_reader.Reader{Reader: reader})
}

// DecodeJSONConfigStrict reads standard RFC 8259 JSON without comment-stripping.
func DecodeJSONConfigStrict(reader io.Reader) (*conf.Config, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, errors.New("failed to read config file").Base(err)
	}
	return decodeJSON(data)
}

func decodeJSON(data []byte) (*conf.Config, error) {
	config := &conf.Config{}
	err := json.Unmarshal(data, config)
	if err == nil {
		return config, nil
	}

	var offset int64
	switch cause := errors.Cause(err).(type) {
	case *json.SyntaxError:
		offset = cause.Offset
	case *json.UnmarshalTypeError:
		offset = cause.Offset
	}
	if offset <= 0 || offset > int64(len(data)) {
		return nil, errors.New("failed to read config file").Base(err)
	}

	line, char := 1, 0
	for _, b := range data[:offset] {
		if b == '\n' {
			line++
			char = 0
		} else {
			char++
		}
	}
	return nil, errors.New("failed to read config file at line ", line, " char ", char).Base(err)
}

func LoadJSONConfig(reader io.Reader) (*configpb.Config, error) {
	jsonConfig, err := DecodeJSONConfig(reader)
	if err != nil {
		return nil, err
	}

	pbConfig, err := jsonConfig.Build()
	if err != nil {
		return nil, errors.New("failed to parse json config").Base(err)
	}

	return pbConfig, nil
}
