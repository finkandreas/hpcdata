package handler

import (
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/golang-jwt/jwt/v5"
	"github.com/snapcore/snapd/randutil"
	"golang.org/x/oauth2"

	"cscs.ch/hpcdata/logging"
	"cscs.ch/hpcdata/util"
)

type debugTransport struct {
}

func (dt debugTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	logger := logging.GetReqLogger(r)
	reqData, err := httputil.DumpRequest(r, true)
	if err != nil {
		logger.Error().Err(err).Msg("Failed dumping request")
	} else {
		logger.Debug().Msgf("Request dump: %v", string(reqData))
	}

	resp, err := http.DefaultTransport.RoundTrip(r)
	if resp != nil {
		respData, err := httputil.DumpResponse(resp, true)
		if err != nil {
			logger.Error().Err(err).Msg("Failed dumping response")
		} else {
			logger.Debug().Msgf("Response dump: %v", string(respData))
		}
	}
	return resp, err
}

func GetOidcLoginHandler(config *util.Config) func(w http.ResponseWriter, r *http.Request) {
	return wrap(&oidcLoginHandler{config})
}

type oidcLoginHandler struct {
	config *util.Config
}

func (o *oidcLoginHandler) Get(w http.ResponseWriter, r *http.Request) {
	logger := logging.GetReqLogger(r)
	redirect_query := r.URL.Query().Get("redirect")
	if redirect_query == "" {
		redirect_query = "/"
	}
	if !strings.HasPrefix(redirect_query, "/") {
		pie(logger.Error, condition_error{"Invalid redirect"}, "", http.StatusBadRequest)
	}

	if strings.HasSuffix(r.URL.Path, "/auth") {
		// first check if we are already authorized - we enforce an online check, i.e. KC must validate the token.
		if authorized, _ := is_authorized(r, w, true); authorized {
			// we are already authorized, and the session was validated online - no need to go through the full OAuth2 workflow
			http.Redirect(w, r, redirect_query, http.StatusFound) // #nosec G710
			return
		}
		// Redirect user to consent page to ask for permission
		// for the scopes specified above.
		verifier := oauth2.GenerateVerifier()
		nonce, err := randutil.CryptoToken(16)
		pie(logger.Error, err, "Failed creating random token", http.StatusInternalServerError)
		url := oauth2_config.AuthCodeURL(nonce, oauth2.AccessTypeOnline, oauth2.SetAuthURLParam("claims", `{"id_token":{"groups":{"essential":true}}}`), oauth2.S256ChallengeOption(verifier))
		session := GetSessionStore().GetSession(r, nonce)
		session.Values["redirect"] = redirect_query
		session.Values["verifier"] = verifier
		session.Options.MaxAge = 600 // Maximum time of 10 minutes to finalize login procedure
		if err := session.Save(r, w); err != nil {
			logger.Error().Err(err).Msg("Failing storing session")
		}
		http.Redirect(w, r, url, http.StatusFound)
	} else if strings.HasSuffix(r.URL.Path, "callback") {
		ctx := r.Context()
		// debug requests/responses from the client
		my_debug_transport := &debugTransport{}
		my_http_client := &http.Client{Transport: my_debug_transport}
		ctx = context.WithValue(ctx, oauth2.HTTPClient, my_http_client)
		code := r.URL.Query().Get("code")
		if code == "" {
			logger.Error().Msgf("No code received from authorization server. URL=%v", r.URL)
			pie(logger.Error, condition_error{"No code received from authorization server"}, "", http.StatusBadRequest)
		}
		state := r.URL.Query().Get("state")
		if state == "" {
			logger.Error().Msgf("No state received from authorization server. URL=%v", r.URL)
			pie(logger.Error, condition_error{"No state received from authorization server"}, "", http.StatusBadRequest)
		}
		session := GetSessionStore().GetSession(r, state)
		verifier, exists := session.Values["verifier"]
		if !exists {
			_, _ = w.Write([]byte("Authentication timed out"))
			return
		}
		tok, err := oauth2_config.Exchange(ctx, code, oauth2.VerifierOption(verifier.(string)))
		pie(logger.Error, err, "Failed retrieving token", http.StatusInternalServerError)

		// test token
		_, err = oauth2_config.Client(ctx, tok).Get(o.config.OpenID.UserinfoURL) // #nosec G704
		pie(logger.Error, err, "Failed getting userinfo", http.StatusInternalServerError)

		sessionAuth := GetSessionStore().GetSession(r, sessionAuth)
		sessionAuth.Values[sessionAuthTokenKey] = *tok
		sessionAuth.Values[sessionAuthIdTokenKey] = tok.Extra("id_token")
		if err := sessionAuth.Save(r, w); err != nil {
			pie(logger.Error, err, "Failed storing session", http.StatusInternalServerError)
		}
		if access_token, err := jwt_parse(tok.AccessToken); err != nil {
			pie(logger.Error, err, "Failed parsing JWT", http.StatusInternalServerError)
		} else if access_token.Claims != nil {
			if sid, ok := access_token.Claims.(jwt.MapClaims)["sid"].(string); ok {
				session_state := r.URL.Query().Get("session_state")
				if session_state != sid {
					// This can probably be removed, the reason is to trace if sid != session_state at any time.
					logger.Warn().Msgf("sid and session_state do not match. sid=%v, session_state=%v", sid, session_state)
				}
			}
		}
		http.Redirect(w, r, session.Values["redirect"].(string), http.StatusFound)
	} else {
		http.Error(w, "Bad request", http.StatusBadRequest)
	}
}

func forward_to_auth(w http.ResponseWriter, r *http.Request, cfg *util.Config) {
	auth_url := fmt.Sprintf("/oauth2/auth?redirect=%v", url.QueryEscape(r.URL.String()))
	http.Redirect(w, r, auth_url, http.StatusFound)
}

// Returns true if the user is authorized at all, i.e. the user successfully logged in through keycloak
// enforce_online - If true, then irrespective of the validity of a JWT, the /userinfo endpoint will be contacted
//
//	otherwise a user is considered authorized if the JWT has not expired yet, if it is expired it
//	will do an online validation, i.e. same as enforce_online=true
//
// returns as second argument a list of claims, i.e. the username and the groups the user belongs to
func is_authorized(r *http.Request, w http.ResponseWriter, enforce_online bool) (bool, []string) {
	logger := logging.GetReqLogger(r)
	session := GetSessionStore().GetSession(r, sessionAuth)
	if token, exists := session.Values[sessionAuthTokenKey]; exists {
		tok := token.(oauth2.Token)
		// the documention of jwt.Parse suggest to use WithValidMethods() as parser option, however keyfunc implicitly is doing this.
		// From the documentation at: https://pkg.go.dev/github.com/MicahParks/keyfunc/v2#section-readme
		// This package will check the alg in each JWK. If present, it will confirm the same alg is in a given JWT's header before returning the key for signature verification.
		// If the algs do not match, keyfunc.ErrJWKAlgMismatch will prevent the key being used for signature verification. If the alg is not present in the JWK, this check will not occur.
		access_token, err := jwt_parse(tok.AccessToken)

		if err != nil {
			if errors.Is(err, jwt.ErrTokenExpired) {
				ctx := context.Background()
				if token_new, err := oauth2_config.TokenSource(ctx, &tok).Token(); err != nil {
					// session already expired on the oauth2 provider side, and cannot be refreshed anymore
					logger.Debug().Msgf("'Failed getting token from tokensource, i.e. token could not be refreshed. err=%v", err)
					_ = GetSessionStore().Delete(r, w, session)
					return false, nil
				} else {
					// token was refreshed, save the refreshed token in the session
					// this is an online action, i.e. enforce_online is implicitly fulfilled
					if *token_new == tok {
						logger.Warn().Msg("Token before and after refresh is the same and did not change")
					}
					session := GetSessionStore().GetSession(r, sessionAuth)
					session.Values[sessionAuthTokenKey] = *token_new
					session.Values[sessionAuthIdTokenKey] = token_new.Extra("id_token")
					if err := session.Save(r, w); err != nil {
						pie(logger.Error, err, "Failed storing session", http.StatusInternalServerError)
					}
					return is_authorized(r, w, enforce_online)
				}
			} else {
				logger.Error().Err(err).Msg("Failed parsing JWT")
				return false, nil
			}
		} // err != nil

		if enforce_online == false && access_token.Valid {
			return true, authorized_claims(access_token)
		}
		if enforce_online {
			ctx := context.Background()
			client := oauth2_config.Client(ctx, &tok)
			// #nosec G704
			if resp, err := client.Get(userinfo_endpoint); err != nil {
				logger.Error().Err(err).Msg("Failed calling userinfo endpoint")
				return false, nil
			} else {
				if resp.StatusCode >= 400 {
					respBody, _ := io.ReadAll(resp.Body)
					logger.Warn().Msgf("userinfo endpoint returned statuscode=%v, which indicates an error, body=%v", resp.StatusCode, string(respBody))
					return false, nil
				}
				return true, authorized_claims(access_token)
			}
		}
	}

	return false, nil
}

// returns a list where the first entry is the username this token belongs to
// and the rest are the groups the user is part of
func authorized_claims(token *jwt.Token) []string {
	if token == nil {
		return []string{}
	}
	var ret []string
	mapclaims := token.Claims.(jwt.MapClaims)
	if username, exists := mapclaims["preferred_username"]; exists == false {
		logging.Errorf(condition_error{"JWT claims did not include the username"}, "JWT claims did not include the username. All claims=%#v", mapclaims)
	} else {
		ret = append(ret, username.(string))
		if groupclaims, ok := mapclaims["groups"].([]any); ok {
			for _, g := range groupclaims {
				// group names are of the form `/my_group`, hence we skip the first character.
				ret = append(ret, g.(string)[1:])
			}
		}
	}
	return ret
}

var oauth2_config *oauth2.Config
var userinfo_endpoint string

func InitOAuth2(config *util.Config) {
	oauth2_config = &oauth2.Config{
		ClientID:     config.OpenID.ClientId,
		ClientSecret: config.OpenID.ClientSecret,
		Scopes:       []string{"openid", "profile", "email"},
		RedirectURL:  config.OpenID.RedirectURL,
		Endpoint: oauth2.Endpoint{
			AuthURL:  config.OpenID.AuthURL,
			TokenURL: config.OpenID.TokenURL,
		},
	}
	userinfo_endpoint = config.OpenID.UserinfoURL
	gob.Register(oauth2.Token{})
}
