package handler

import (
	"fmt"
	"net/http"

	"cscs.ch/hpcdata/util"
)

func GetPlotHandler(config *util.Config) func(w http.ResponseWriter, r *http.Request) {
	return wrap(&plotHandler{config})
}

type plotHandler struct {
	config *util.Config
}

func (o *plotHandler) Get(w http.ResponseWriter, r *http.Request) {
	if authorized, claims := is_authorized(r, w, false); authorized {
		_, _ = w.Write(fmt.Appendf(nil, "authorized with claims=%v", claims))
	} else {
		forward_to_auth(w, r, o.config)
	}
}
