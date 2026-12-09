package handler

import (
	"fmt"
	"net/http"

	"cscs.ch/hpcdata/util"
	"golang.org/x/oauth2"
)

func GetPlotHandler(config *util.Config) func(w http.ResponseWriter, r *http.Request) {
	return wrap(&plotHandler{config})
}

type plotHandler struct {
	config *util.Config
}

func (o *plotHandler) Get(w http.ResponseWriter, r *http.Request) {
	if authorized, claims := is_authorized(r, w, false); authorized {
		_, _ = w.Write(fmt.Appendf(nil, "authorized with claims=%v\n", claims))
		session := GetSessionStore().GetSession(r, sessionAuth)
		if token, exists := session.Values[sessionAuthTokenKey]; exists {
			tok := token.(oauth2.Token)
			_, _ = w.Write(fmt.Appendf(nil, "JWT=%v\n", tok.AccessToken))
		}
	} else {
		forward_to_auth(w, r, o.config)
	}
}
