package kmon

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/pliu/kmon/pkg/config"
	"github.com/twmb/franz-go/pkg/kgo"
)

func cloneKafkaConfig(cfg *config.KafkaConfig) *config.KafkaConfig {
	if cfg == nil {
		return nil
	}
	snapshot := *cfg
	snapshot.SeedBrokers = slices.Clone(cfg.SeedBrokers)
	return &snapshot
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
	return validateTopicName("producerMonitoringTopic", topic)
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

// Allow underscores in local broker names, including Compose service names.
var brokerLabel = regexp.MustCompile(`^[a-zA-Z0-9_]([a-zA-Z0-9_-]{0,61}[a-zA-Z0-9_])?$`)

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
	host = strings.TrimSuffix(host, ".")
	if len(host) > 253 {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if !brokerLabel.MatchString(label) {
			return false
		}
	}
	return true
}
