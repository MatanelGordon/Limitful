package redis

import (
	_ "embed"

	goredis "github.com/redis/go-redis/v9"
)

// Every Redis operation of this package is one of these scripts, because Redis
// runs a script as a single atomic step.
var (
	//go:embed lua/prelude.lua
	preludeSource string
	//go:embed lua/heartbeat.lua
	heartbeatSource string
	//go:embed lua/remove.lua
	removeSource string
	//go:embed lua/claims.lua
	claimsSource string
	//go:embed lua/rate.lua
	rateSource string

	heartbeatScript = goredis.NewScript(preludeSource + heartbeatSource)
	removeScript    = goredis.NewScript(removeSource)
	claimsScript    = goredis.NewScript(preludeSource + claimsSource)
	rateScript      = goredis.NewScript(preludeSource + rateSource)
)
