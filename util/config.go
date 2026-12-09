package util

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/go-sql-driver/mysql"
	"gopkg.in/yaml.v3"
)

type ServerConfig struct {
	Address     string `yaml:"address"`
	Port        int    `yaml:"port"`
	MaxBodySize int64  `yaml:"max_body_size"`
}
type DatabaseConfig struct {
	User     string `yaml:"user"`
	Password string `yaml:"password"`
	Address  string `yaml:"address"`
	Net      string `yaml:"net"`
	Name     string `yaml:"dbname"`
}
type ElasticConfig struct {
	URL      string `yaml:"url"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
}
type VictoriaMetricsConfig struct {
	URL   string `yaml:"url"`
	Token string `yaml:"token"`
}
type SecurityConfig struct {
	AllowAnyJob []string `yaml:"allow_any_job"`
}
type ClusterConfig struct {
	Name        string `yaml:"name"`
	F7tURL      string `yaml:"f7t_url"`
	ElasticName string `yaml:"elastic_name"`
}
type RedisConfig struct {
	Address  string `yaml:"address"`
	Password string `yaml:"password"`
}
type OpenIDConfig struct {
	ClientId     string   `yaml:"client_id"`
	ClientSecret string   `yaml:"client_secret"`
	RedirectURL  string   `yaml:"redirect_url"`
	AuthURL      string   `yaml:"auth_url"`
	TokenURL     string   `yaml:"token_url"`
	UserinfoURL  string   `yaml:"userinfo_url"`
	LogoutURL    string   `yaml:"logout_url"`
	OauthSigners []string `yaml:"signers"`
}
type WebsessionConfig struct {
	CookieSecret string `yaml:"cookie_secret"`
	MaxAge       int    `yaml:"max_age"`
	CookiePath   string `yaml:"cookie_path"`
}
type Config struct {
	Server          ServerConfig          `yaml:"server"`
	Database        DatabaseConfig        `yaml:"db"`
	Elastic         ElasticConfig         `yaml:"elastic"`
	VictoriaMetrics VictoriaMetricsConfig `yaml:"victoriametrics"`
	OpenID          OpenIDConfig          `yaml:"openid"`
	Clusters        []ClusterConfig       `yaml:"clusters"`
	Security        SecurityConfig        `yaml:"security"`
	RedisConfig     RedisConfig           `yaml:"redis"`
	Websession      WebsessionConfig      `yaml:"websession"`
}

func ReadConfig(path string) *Config {
	var config Config
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		log.Panicf("Error opening config file at path %v. err=%v", path, err)
	}
	if err := yaml.Unmarshal(data, &config); err != nil {
		log.Panicf("Error unmarshaling config file from YAML at path %v. err=%v", path, err)
	}

	// overwrite secrets from environment variables, if they are set (also overwrite even if the value is an empty string - if the env-variable exists, it will overwrite)
	if envvar, ok := os.LookupEnv("ELASTIC_PASSWORD"); ok {
		config.Elastic.Password = envvar
	}
	if envvar, ok := os.LookupEnv("HPCDATA_DATABASE_PASSWORD"); ok {
		config.Database.Password = envvar
	}
	if envvar, ok := os.LookupEnv("REDIS_PASSWORD"); ok {
		config.RedisConfig.Password = envvar
	}
	if envvar, ok := os.LookupEnv("VICTORIAMETRICS_TOKEN"); ok {
		config.VictoriaMetrics.Token = envvar
	}
	if envvar, ok := os.LookupEnv("COOKIE_SECRET"); ok {
		config.Websession.CookieSecret = envvar
	}
	if envvar, ok := os.LookupEnv("OIDC_CLIENT_ID"); ok {
		config.OpenID.ClientId = envvar
	}
	if envvar, ok := os.LookupEnv("OIDC_CLIENT_SECRET"); ok {
		config.OpenID.ClientSecret = envvar
	}

	if config.Database.Address == "" ||
		config.Database.User == "" ||
		config.Database.Password == "" ||
		config.Database.Net == "" ||
		config.Database.Name == "" {
		log.Fatalf("Database config section does not pass sanity checks. URL, Username and Password must all not be empty")
	}
	if config.Elastic.URL == "" ||
		config.Elastic.Username == "" ||
		config.Elastic.Password == "" {
		log.Fatalf("Elastic config section does not pass sanity checks. URL, Username and Password must all not be empty")
	}

	if config.VictoriaMetrics.URL == "" ||
		config.VictoriaMetrics.Token == "" {
		log.Fatalf("VictoriaMetrics config section does not pass sanity checks. URL and Token must both not be empty")
	}

	if len(config.OpenID.OauthSigners) == 0 {
		log.Fatalf("OpenId.OauthSigners config section does not pass sanity checks. It must contain at least one certificates URL which signs JWTs")
	}
	if config.OpenID.ClientId == "" || config.OpenID.ClientSecret == "" || config.OpenID.AuthURL == "" || config.OpenID.TokenURL == "" || config.OpenID.RedirectURL == "" {
		log.Fatalf("OpenId config section does not pass sanity checks. ClientId, ClientSecret, AuthURL, TokenURL, RedirectURL are mandatory fields")
	}

	if config.Websession.CookiePath == "" || config.Websession.CookieSecret == "" || config.Websession.MaxAge == 0 {
		log.Fatalf("Websession config does not pass sanity checks. CookiePath, CookieSecret and MaxAge are mandatory")
	}

	if config.RedisConfig.Address == "" || config.RedisConfig.Password == "" {
		log.Fatalf("Redis config section does not pass sanity checks. It must contain the Address and Password")
	}

	return &config
}

func (c *Config) GetClusterConfig(cluster string) (*ClusterConfig, error) {
	for _, cc := range c.Clusters {
		if cc.Name == cluster {
			return &cc, nil
		}
	}
	return nil, fmt.Errorf("Could not find cluster config for name=%s", cluster)
}

func (cfg *Config) GetDBPath() string {
	mysqlConfig := mysql.NewConfig()
	mysqlConfig.User = cfg.Database.User
	mysqlConfig.Passwd = cfg.Database.Password
	mysqlConfig.Addr = cfg.Database.Address
	mysqlConfig.DBName = cfg.Database.Name
	mysqlConfig.Net = cfg.Database.Net
	mysqlConfig.ParseTime = true
	mysqlConfig.Loc = time.Local
	return mysqlConfig.FormatDSN()
}
