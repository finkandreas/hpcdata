package handler

import "cscs.ch/hpcdata/util"

func Init(config *util.Config) {
	InitRedis(config.RedisConfig)
	InitSessionStore(config)
	InitOAuth2(config)
	for _, jwt_signing_url := range config.OpenID.OauthSigners {
		PrepareJwksKeyfunc(jwt_signing_url)
	}
}
