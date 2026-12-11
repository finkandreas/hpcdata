package handler

import (
	"net/http"

	"github.com/boj/redistore/v2"
	"github.com/gorilla/sessions"

	"cscs.ch/hpcdata/logging"
	"cscs.ch/hpcdata/util"
)

type SessionStore struct {
	*redistore.RediStore
}

var sessionStore SessionStore

const sessionAuth = "hpcdata_oidc_session"
const sessionAuthTokenKey = "token"
const sessionAuthIdTokenKey = "id_token"

func InitSessionStore(config *util.Config) {
	var err error
	if sessionStore.RediStore, err = redistore.NewStore(
		redistore.KeysFromStrings(config.Websession.CookieSecret),
		redistore.WithMaxAge(config.Websession.MaxAge),
		redistore.WithDefaultMaxAge(config.Websession.MaxAge),
		redistore.WithMaxLength(1048576),
		redistore.WithDBNum(1),
		redistore.WithKeyPrefix("websession_"),
		redistore.WithAddress("tcp", config.RedisConfig.Address),
		redistore.WithPassword(config.RedisConfig.Password),
	); err != nil {
		logging.Error(err, "Error creating websessions store")
		panic(err)
	}
}

func GetSessionStore() *SessionStore {
	return &sessionStore
}

func (s *SessionStore) GetSession(r *http.Request, session_name string) *sessions.Session {
	if session, err := sessionStore.Get(r, session_name); err != nil {
		logging.Errorf(err, "Failed retrieving web session, err=%v", err)
		session, _ := sessionStore.New(r, "")
		return session
	} else {
		return session
	}
}
