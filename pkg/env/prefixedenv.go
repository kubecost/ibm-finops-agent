package env

import (
	"sync"

	"github.com/opencost/opencost/core/pkg/log"
	"github.com/spf13/viper"
)

// warnedUnprefixed holds the unprefixed names that have already produced a deprecation warning.
var warnedUnprefixed sync.Map

// getValuePreferringPrefix reads a setting whose unprefixed name is deprecated. The prefixed name wins.
// The unprefixed name is still read when it is the only one set, and a deprecation warning is logged
// once per name. Settings that do not go through this function keep using
// getValueWithPotentialPrefixOrDefault, which reads the unprefixed name first.
func getValuePreferringPrefix[T any](envVariable string, prefix string, defaultValue T, convert func(any) T) T {
	prefixed := prefix + envVariable
	if envValue := viper.Get(prefixed); envValue != nil {
		return convert(envValue)
	}
	if envValue := viper.Get(envVariable); envValue != nil {
		if _, warned := warnedUnprefixed.LoadOrStore(envVariable, struct{}{}); !warned {
			log.Warnf("Environment variable %s is deprecated, set %s instead. %s is still used because %s is not set.",
				envVariable, prefixed, envVariable, prefixed)
		}
		return convert(envValue)
	}
	return convert(defaultValue)
}
