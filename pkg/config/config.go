package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"strings"
)

type KMonConfig struct {
	ProducerKafkaConfig             *KafkaConfig `json:"producerKafkaConfig" validate:"required"`
	ConsumerKafkaConfig             *KafkaConfig `json:"consumerKafkaConfig,omitempty"`
	ProducerMonitoringTopic         string       `json:"producerMonitoringTopic" validate:"required,min=1"`
	ConsumerMonitoringTopic         string       `json:"consumerMonitoringTopic,omitempty"`
	SampleFrequencyMs               int          `json:"sampleFrequencyMs,omitempty"`
	StatsWindowSeconds              int          `json:"statsWindowSeconds,omitempty"`
	TopicReconciliationFrequencyMin int          `json:"topicReconciliationFrequencyMin,omitempty"`
}

type KafkaConfig struct {
	SeedBrokers []string `json:"seedBrokers" validate:"required,min=1,dive,min=1"`
}

func (cfg *KMonConfig) GetSampleFrequencyMs() int {
	if cfg.SampleFrequencyMs != 0 {
		return cfg.SampleFrequencyMs
	}
	return 100
}

func (cfg *KMonConfig) GetStatsWindowSeconds() int {
	if cfg.StatsWindowSeconds != 0 {
		return cfg.StatsWindowSeconds
	}
	return 60
}

func (cfg *KMonConfig) String() string {
	data, _ := json.Marshal(cfg)
	return string(data)
}

func (cfg *KMonConfig) GetTopicReconciliationFrequencyMin() int {
	if cfg.TopicReconciliationFrequencyMin != 0 {
		return cfg.TopicReconciliationFrequencyMin
	}
	return 60
}

const jsonRequirement = "one JSON configuration object is required"

func GetKMonConfigFromBytes(data *[]byte) (*KMonConfig, error) {
	decoder := json.NewDecoder(bytes.NewReader(*data))
	decoder.DisallowUnknownFields()
	var cfg *KMonConfig
	if err := decoder.Decode(&cfg); err != nil {
		return nil, configDecodeError(err)
	}
	if cfg == nil {
		return nil, errors.New(jsonRequirement)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return nil, errors.New(jsonRequirement + ": unexpected trailing input")
	}
	return cfg, nil
}

// Decoder messages can include input characters and entire numeric values.
func configDecodeError(err error) error {
	switch e := err.(type) {
	case *json.SyntaxError:
		return fmt.Errorf("%s: invalid syntax at byte %d", jsonRequirement, e.Offset)
	case *json.UnmarshalTypeError:
		if e.Field == "" {
			return errors.New(jsonRequirement)
		}
		expected := e.Type.String()
		switch e.Type.Kind() {
		case reflect.Int:
			expected = "integer"
		case reflect.Struct:
			expected = "object"
		case reflect.Slice:
			expected = "array of strings"
		}
		return fmt.Errorf("%s: %s expected %s", jsonRequirement, e.Field, expected)
	}
	if err == io.ErrUnexpectedEOF {
		return errors.New(jsonRequirement + ": incomplete JSON")
	}
	// encoding/json has no exported error type for unknown fields.
	if quoted, ok := strings.CutPrefix(err.Error(), "json: unknown field "); ok {
		if name, err := strconv.Unquote(quoted); err == nil {
			return fmt.Errorf("%s: unknown field %q", jsonRequirement, name)
		}
	}
	return errors.New(jsonRequirement)
}
