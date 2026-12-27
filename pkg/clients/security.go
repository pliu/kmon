package clients

import (
	"context"
	"errors"

	"github.com/pliu/kmon/pkg/config"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// securityOptions returns no options only for a config that asks for neither
// TLS nor SASL. It loads a config that has not been loaded yet.
func securityOptions(cfg *config.KafkaConfig) ([]kgo.Opt, error) {
	loaded, err := cfg.LoadSecurity()
	if err != nil {
		return nil, err
	}
	security := loaded.Security()
	if security == nil {
		return nil, nil
	}

	var opts []kgo.Opt
	if settings := security.TLS(); settings != nil {
		opts = append(opts, kgo.DialTLSConfig(settings))
	}
	if name, username, password, ok := security.SASL(); ok {
		mechanism, err := saslMechanism(name, username, password)
		if err != nil {
			return nil, err
		}
		// Pass a single mechanism so the client cannot fall back to a weaker one.
		opts = append(opts, kgo.SASL(quietMechanism{mechanism}))
	}
	return opts, nil
}

func saslMechanism(name, username, password string) (sasl.Mechanism, error) {
	switch name {
	case "PLAIN":
		return plain.Auth{User: username, Pass: password}.AsMechanism(), nil
	case "SCRAM-SHA-256":
		return scram.Auth{User: username, Pass: password}.AsSha256Mechanism(), nil
	case "SCRAM-SHA-512":
		return scram.Auth{User: username, Pass: password}.AsSha512Mechanism(), nil
	}
	return nil, errors.New("sasl.mechanism is unsupported")
}

// The SCRAM library's errors can quote server text and a value derived from
// the password, so report this one instead.
var errSASLExchange = errors.New("SASL authentication exchange failed")

type quietMechanism struct{ sasl.Mechanism }

func (m quietMechanism) Authenticate(ctx context.Context, host string) (sasl.Session, []byte, error) {
	session, first, err := m.Mechanism.Authenticate(ctx, host)
	if err != nil {
		return nil, nil, errSASLExchange
	}
	return quietSession{session}, first, nil
}

type quietSession struct{ sasl.Session }

func (s quietSession) Challenge(challenge []byte) (bool, []byte, error) {
	done, next, err := s.Session.Challenge(challenge)
	if err != nil {
		return false, nil, errSASLExchange
	}
	return done, next, nil
}
