package main

import (
	"io"

	"gopkg.in/yaml.v3"

	"github.com/novirmor/obsd/internal/config"
)

// printConfig writes the effective configuration with secrets redacted:
// the S3 secret key and a password in the catalog DSN.
func printConfig(w io.Writer, c *config.Config) error {
	redacted := *c
	if redacted.S3.SecretKey != "" {
		redacted.S3.SecretKey = config.Redacted
	}
	redacted.Storage.Catalog.DSN = config.RedactDSN(redacted.Storage.Catalog.DSN)
	enc := yaml.NewEncoder(w)
	enc.SetIndent(2)
	return enc.Encode(&redacted)
}
