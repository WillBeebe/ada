// Package cli registers the optional Ada conversation CLI capability (AV) with
// github.com/WillBeebe/ada/internal/adacli. It lives outside conversation's own
// internal/ directory so the compatibility distribution
// (github.com/WillBeebe/ada/bundle) can compose it statically alongside core
// and adapter hooks without init() registration or exposing ada-conversation
// types inside adacli.
package cli

import (
	"context"
	"flag"
	"io"

	"github.com/WillBeebe/ada/internal/adacli"
)

// Hook returns a fresh per-invocation conversation capability hook for
// adacli.Run. Env-sourced tokens and endpoint URLs are cleared before
// registering FlagSet defaults so -help and parse errors never print secret
// values, and are applied only at Run time when the corresponding flag is empty.
func Hook() *adacli.ConversationHook {
	var (
		opts        conversationCLIOptions
		envBearer   string
		envASRAuth  string
		envLLMAuth  string
		envASREndpt string
		envLLMEndpt string
	)
	return &adacli.ConversationHook{
		BindFlags: func(fs *flag.FlagSet) {
			opts = defaultConversationCLIOptions()
			envBearer = opts.BearerToken
			envASRAuth = opts.ASRAuthToken
			envLLMAuth = opts.LLMAuthToken
			envASREndpt = opts.ASREndpoint
			envLLMEndpt = opts.LLMEndpoint
			// Keep env-sourced tokens and endpoint URLs out of FlagSet defaults
			// so -help and parse errors never print secret values.
			opts.BearerToken = ""
			opts.ASRAuthToken = ""
			opts.LLMAuthToken = ""
			opts.ASREndpoint = ""
			opts.LLMEndpoint = ""
			bindConversationFlags(fs, &opts)
		},
		Run: func(ctx context.Context, out io.Writer) error {
			if opts.BearerToken == "" {
				opts.BearerToken = envBearer
			}
			if opts.ASRAuthToken == "" {
				opts.ASRAuthToken = envASRAuth
			}
			if opts.LLMAuthToken == "" {
				opts.LLMAuthToken = envLLMAuth
			}
			if opts.ASREndpoint == "" {
				opts.ASREndpoint = envASREndpt
			}
			if opts.LLMEndpoint == "" {
				opts.LLMEndpoint = envLLMEndpt
			}
			return runConversationHost(ctx, out, opts)
		},
	}
}
