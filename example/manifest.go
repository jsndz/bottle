// Package example provides the bundled frontend and backend manifest.
package example

import _ "embed"

//go:embed app.json
var Manifest string
