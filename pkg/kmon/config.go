package kmon

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/twmb/franz-go/pkg/kgo"
)

func cloneKafkaConfig(cfg *config.KafkaConfig) *config.KafkaConfig {
	return cfg.Clone()
}

// Check before multiplication, since overflow can also wrap to a positive duration.
func checkedDuration(field string, value int, unit time.Duration) (time.Duration, error) {
	limit := math.MaxInt64 / int64(unit)
	if value <= 0 || int64(value) > limit {
		return 0, fmt.Errorf("%s must be zero for the default or between 1 and %d", field, limit)
	}
	return time.Duration(value) * unit, nil
}

var kafkaTopicName = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)

func validateTopicName(field, name string) error {
	if name == "." || name == ".." || !kafkaTopicName.MatchString(name) {
		return fmt.Errorf("%s must contain 1 to 249 ASCII letters, digits, dots, underscores or hyphens and cannot be . or ..", field)
	}
	return nil
}

func validateMonitorConfig(cfg *config.KMonConfig) (sampleFrequency, statsWindow time.Duration, err error) {
	sampleFrequency, err = checkedDuration("sampleFrequencyMs", cfg.GetSampleFrequencyMs(), time.Millisecond)
	if err != nil {
		return 0, 0, err
	}
	statsWindow, err = checkedDuration("statsWindowSeconds", cfg.GetStatsWindowSeconds(), time.Second)
	if err != nil {
		return 0, 0, err
	}
	if consumer := cfg.ConsumerKafkaConfig; consumer != nil {
		if err := validateTopicName("consumerMonitoringTopic", cfg.ConsumerMonitoringTopic); err != nil {
			return 0, 0, err
		}
		if err := validateKafkaSeeds(consumer.SeedBrokers); err != nil {
			return 0, 0, fmt.Errorf("consumerKafkaConfig.%w", err)
		}
		if err := consumer.ValidateSecurity(); err != nil {
			return 0, 0, fmt.Errorf("consumerKafkaConfig.%w", err)
		}
	}
	return sampleFrequency, statsWindow, nil
}

func validateProducerConfig(cfg *config.KafkaConfig, topic string) error {
	if cfg == nil {
		return fmt.Errorf("missing producerKafkaConfig")
	}
	if err := validateKafkaSeeds(cfg.SeedBrokers); err != nil {
		return fmt.Errorf("producerKafkaConfig.%w", err)
	}
	if err := validateTopicName("producerMonitoringTopic", topic); err != nil {
		return err
	}
	if err := cfg.ValidateSecurity(); err != nil {
		return fmt.Errorf("producerKafkaConfig.%w", err)
	}
	return nil
}

func validateManagerConfig(cfg *config.KMonConfig) (time.Duration, error) {
	interval, err := checkedDuration("topicReconciliationFrequencyMin", cfg.GetTopicReconciliationFrequencyMin(), time.Minute)
	if err != nil {
		return 0, err
	}
	return interval, validateProducerConfig(cfg.ProducerKafkaConfig, cfg.ProducerMonitoringTopic)
}

// Load only validated configs. Both return a deep copy, and loading an
// already loaded config reads nothing.
func loadProducer(cfg *config.KMonConfig) (*config.KafkaConfig, error) {
	loaded, err := cfg.ProducerKafkaConfig.LoadSecurity()
	if err != nil {
		return nil, fmt.Errorf("producerKafkaConfig.%w", err)
	}
	return loaded, nil
}

// loadConsumer returns nil in ordinary mode.
func loadConsumer(cfg *config.KMonConfig) (*config.KafkaConfig, error) {
	if cfg.ConsumerKafkaConfig == nil {
		return nil, nil
	}
	loaded, err := cfg.ConsumerKafkaConfig.LoadSecurity()
	if err != nil {
		return nil, fmt.Errorf("consumerKafkaConfig.%w", err)
	}
	return loaded, nil
}

var errInvalidSeeds = errors.New("seedBrokers must list at least one host or IP address with optional ports from 1 to 65535")

// Validate locally without starting a client or resolving names. Franz-go
// allows bare hosts and IPv6 literals, and defers some errors to dial.
func validateKafkaSeeds(seeds []string) error {
	if err := kgo.ValidateOpts(kgo.SeedBrokers(seeds...)); err != nil {
		return errInvalidSeeds
	}
	for _, seed := range seeds {
		if !validKafkaSeed(seed) {
			return errInvalidSeeds
		}
	}
	return nil
}

func validKafkaSeed(seed string) bool {
	if seed == "" || strings.ContainsAny(seed, " \t\r\n/?#@,") {
		return false
	}
	if _, err := netip.ParseAddr(seed); err == nil {
		return true
	}
	if strings.HasPrefix(seed, "[") && strings.HasSuffix(seed, "]") {
		_, err := netip.ParseAddr(seed[1 : len(seed)-1])
		return err == nil
	}
	host := seed
	if strings.Contains(seed, ":") {
		var port string
		var err error
		host, port, err = net.SplitHostPort(seed)
		if err != nil || host == "" {
			return false
		}
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return false
		}
		if strings.HasPrefix(seed, "[") {
			_, err := netip.ParseAddr(host)
			return err == nil
		}
	}
	return config.ValidHostName(host)
}
