// Package deploy holds the manifests that init and join install.
package deploy

import "embed"

//go:embed *.yaml
var Files embed.FS
